"""Пул воркеров: исполняет задачи прогонов из очереди (план, §9, этап 5).

Воркер забирает задачи у брокера (RabbitMQ с ручным ack или in-process),
исполняет прогон движком (по умолчанию ядро GraphRunner на EchoMock,
ENGINE=langgraph — компиляция в StateGraph §7.2) и публикует события
трассы в шину для SSE. Идемпотентность (§9.2): idempotency_key задачи
сверяется с уже исполненными — дубль отбрасывается до прогона, поэтому
повторная доставка (requeue после смерти воркера) не даёт двойной выдачи.

Этап 7 — контур интеграций собирается по переменным окружения:
  HARNESS_OPENCODE_URL — боевой харнес OpenCode (иначе EchoHarness);
  TOOL_CONNECTOR=mcp   — настоящий MCP-клиент (иначе EchoToolConnector);
  MEMORY_DIR           — файловое хранилище памяти (JsonFileMemory);
  JOURNAL_REPO_DIR     — рабочая копия ZaLooper для журнала изменений,
  GITHUB_TOKEN         — push ветки прогона и pull request (§8.4).
Без переменных всё работает на заглушках — dry-run и CI без токенов.

Отмена прогона (§9.2): cooperative — задача cancel снимает флаг running,
воркер видит его перед запуском следующего узла и завершает прогон
статусом cancelled, сохраняя возобновимый чекпоинт (§8.4).
"""
from __future__ import annotations

import asyncio
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from .broker import Broker, Task, TaskResult
from .checkpoints import Checkpointer, JsonFileCheckpointer
from .echo_mock import EchoMock
from .git_journal import journal_from_config
from .harness import harness_from_config
from .mcp_tools import tool_connector_from_config
from .memory import JsonFileMemory, MemoryPolicy
from .runner import GraphRunner, RunResult, dry_run
from .validate import compile_spec


@dataclass
class WorkerPool:
    """Пул воркеров над брокером: N одновременных задач (§9.1)."""

    broker: Broker
    checkpointer: Checkpointer
    pipelines: dict = field(default_factory=dict)     # id → документ DSL
    workers: int = 4
    engine: str = "core"                              # core | langgraph
    done: dict = field(default_factory=dict)          # idempotency_key → TaskResult
    running: set = field(default_factory=set)         # активные run_id
    cancelled: set = field(default_factory=set)       # запросы отмены
    results: dict = field(default_factory=dict)       # run_id → TaskResult
    _consume_task: asyncio.Task | None = None
    _stopping: bool = False
    _journal_last_sha: str = ""                        # журнал §8.4: SHA коммита
    _journal_pr_url: str = ""                          # и URL pull request

    # ── Жизненный цикл пула ─────────────────────────────────────────────
    async def start(self) -> None:
        """Запустить N воркеров-циклов consume (уровень «прогоны», §9.1)."""
        self._stopping = False
        coros = [self.broker.consume(self._handle, prefetch=1)
                 for _ in range(self.workers)]
        self._consume_task = asyncio.gather(*coros)

    async def stop(self) -> None:
        """Остановить пул: отменить воркер-циклы, закрыть брокера."""
        self._stopping = True
        if self._consume_task is not None:
            self._consume_task.cancel()
            try:
                await self._consume_task
            except asyncio.CancelledError:
                pass                    # штатная отмена воркер-циклов
            except Exception:
                raise                   # прочие сбои не глотаем
            finally:
                self._consume_task = None
        await self.broker.close()

    def submit(self, kind: str, run_id: str, payload: dict | None = None,
               ) -> Task:
        """Поставить задачу в очередь (для API-сервиса и тестов)."""
        task = Task(kind=kind, run_id=run_id,
                   idempotency_key=f"{kind}:{run_id}:{uuid.uuid4().hex[:8]}",
                   payload=payload or {})
        return task

    # ── Обработка задачи воркером ──────────────────────────────────────
    async def _handle(self, task: Task) -> None:
        """Одна задача: идемпотентность → исполнение → результат в шину."""
        if task.idempotency_key in self.done:
            return                          # дубль доставки: уже исполнено (§9.2)
        if task.kind == "cancel":
            self.cancelled.add(task.payload.get("target", task.run_id))
            await self._event("run_cancel_requested", task.run_id)
            self.done[task.idempotency_key] = TaskResult(
                run_id=task.run_id, status="cancelled")
            return

        run_id = task.run_id
        pipeline_id = task.payload.get("pipeline_id", "")
        doc = self.pipelines.get(pipeline_id)
        if doc is None:
            result = TaskResult(run_id=run_id, status="failed",
                               error=f"UnknownPipeline:{pipeline_id}")
            self._finish(task, result)
            return
        spec = compile_spec(doc)
        fixtures = task.payload.get("fixtures") or {}
        mock = EchoMock(mode="fixture", fixtures=fixtures,
                        fail_on=set(task.payload.get("fail_on") or []),
                        delay_s=float(task.payload.get("delay_s") or 0.0))
        if self.engine == "langgraph":
            result = await asyncio.to_thread(
                self._run_langgraph, task, spec, mock)
        else:
            result = await asyncio.to_thread(
                self._run_core, task, spec, mock)
        self._finish(task, result)
        # этап 7: память и журнал — после прогона, сбой не валит воркер
        try:
            self._save_memory(doc, task, result)
        except Exception as exc:  # noqa: BLE001 — память не роняет прогон
            await self._event("memory_error", task.run_id, detail=str(exc)[:160])
        try:
            self._journal_run(doc, task, result)
        except Exception as exc:
            from .git_journal import GitJournalError
            if not isinstance(exc, GitJournalError):
                raise
            await self._event("journal_error", task.run_id, detail=str(exc)[:160])
        await self.publish_trace(task.run_id, result)

    def _run_core(self, task: Task, spec, mock) -> RunResult:
        """Прогон ядром GraphRunner с проверкой отмены после каждого узла."""
        doc = self.pipelines.get(task.payload.get("pipeline_id", ""), {})
        runner = GraphRunner(spec=spec, checkpointer=self.checkpointer,
                             cancel_check=lambda: task.run_id in self.cancelled,
                             harness=harness_from_config(
                                 os.environ.get("HARNESS_OPENCODE_URL"),
                                 fixtures=task.payload.get("fixtures") or {}),
                             tools=tool_connector_from_config(
                                 doc, live=os.environ.get("TOOL_CONNECTOR") == "mcp",
                                 fixtures=task.payload.get("fixtures") or {}))
        runner.registry.mock = mock
        # память (§8.4): заметки прошлых прогонов → слоты {{memory.*}}
        memory = self._load_memory(doc, task)
        if task.payload.get("resume"):
            return runner.run(input_data=None, run_id=task.run_id,
                              resume_run_id=task.run_id)
        return runner.run(input_data=task.payload.get("input") or {},
                          run_id=task.run_id, memory=memory)

    def _journal_run(self, doc: dict, task: Task, result) -> None:
        """Журнал изменений (§8.4): артефакты прогона — в ветку runs/<id>.

        JOURNAL_REPO_DIR — рабочая копия ZaLooper (том в контейнере);
        без неё — NullJournal, прогон не трогает git. push и PR — только
        при GITHUB_TOKEN и pull_request: true в DSL.
        """
        from .git_journal import run_artifacts
        block = doc.get("change_journal") or {}
        if not block:
            return
        repo_dir = os.environ.get("JOURNAL_REPO_DIR")
        journal = journal_from_config(doc, task.run_id, repo_dir=repo_dir)
        entry = run_artifacts(task.run_id, spec_id(doc),
                              doc, {"status": result.status,
                                    "nodes_executed": result.nodes_executed,
                                    "state": result.state})
        sha = journal.commit(entry)
        if repo_dir and block.get("pull_request"):
            journal.push()
            url = journal.pull_request(
                title=f"Прогон {task.run_id}: {spec_id(doc)}",
                body=f"Артефакты прогона {task.run_id} конвейера "
                     f"{spec_id(doc)}. Статус: {result.status}. "
                     f"Узлы: {result.nodes_executed}.")
            self._journal_pr_url = url
        self._journal_last_sha = sha

    def _load_memory(self, doc: dict, task: Task) -> dict | None:
        """Память прогонов из хранилища: MEMORY_DIR задан — JsonFileMemory."""
        if not doc.get("memory"):
            return None
        policy = MemoryPolicy.from_doc(doc)
        memory_dir = os.environ.get("MEMORY_DIR")
        if not memory_dir:
            return None          # без хранилища — слоты остаются заглушками
        store = JsonFileMemory(memory_dir)
        return policy.memory_for_run(store)

    def _save_memory(self, doc: dict, task: Task, result: RunResult) -> None:
        """Сохранить заметки прогона по политике memory.save (§8.4)."""
        block = doc.get("memory")
        if not block:
            return
        policy = MemoryPolicy.from_doc(doc)
        if policy.save_on != "run_end" or result.status != "success":
            return
        memory_dir = os.environ.get("MEMORY_DIR")
        if not memory_dir:
            return
        store = JsonFileMemory(memory_dir)
        notes = {}
        for name in policy.save_fields or []:
            # summary/decisions берутся из выходов узлов прогона
            for out in result.node_outputs.values():
                if isinstance(out, dict) and name in out:
                    notes[name] = out[name]
                    break
        if notes:
            store.save(policy.scope, notes)
            store.prune(policy.retain_days)

    def _run_langgraph(self, task: Task, spec, mock) -> RunResult:
        """Прогон компиляцией в StateGraph (§7.2) — ENGINE=langgraph."""
        from .graph_compile import run_langgraph
        resume = bool(task.payload.get("resume"))
        return run_langgraph(spec, task.payload.get("input") or {},
                             mock=mock, thread_id=task.run_id, resume=resume)

    def _finish(self, task: Task, result) -> None:
        """Зафиксировать итог: идемпотентный ключ, результат, события."""
        if isinstance(result, RunResult):
            result = TaskResult(run_id=task.run_id, status=result.status,
                                error=result.error,
                                summary={"nodes_executed": result.nodes_executed,
                                         "state": result.state})
        self.done[task.idempotency_key] = result
        if task.kind == "run":
            self.results[task.run_id] = result

    async def _event(self, type_: str, run_id: str, **data) -> None:
        await self.broker.publish_event(
            {"type": type_, "run_id": run_id, "ts": time.time(), **data})

    # ── События трассы в шину для SSE ─────────────────────────────────
    async def publish_trace(self, run_id: str, result: RunResult) -> None:
        """Ретранслировать события трассы прогона в шину (SSE, §3)."""
        for ev in result.events:
            await self._event(ev.type, run_id, node=ev.node, detail=ev.detail)

    async def wait_run(self, run_id: str, timeout: float = 30) -> TaskResult:
        """Ждать итог прогона (для тестов): появился в results — готово."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if run_id in self.results:
                return self.results[run_id]
            await asyncio.sleep(0.01)
        raise TimeoutError(f"прогон {run_id} не завершился за {timeout}s")


# ── Быстрый прогон без пула (для API-тестов и CLI) ──────────────────────────

def spec_id(doc: dict) -> str:
    """Идентификатор конвейера из документа DSL (для журнала и событий)."""
    return str(doc.get("id", ""))


def run_task_sync(doc: dict, input_data: dict, *, run_id: str,
                  fixtures: dict | None = None,
                  fail_on: set[str] | None = None,
                  checkpointer: Checkpointer | None = None) -> RunResult:
    """Исполнить прогон напрямую ядром — без брокера (диагностика, CLI)."""
    return dry_run(compile_spec(doc), input_data,
                   mock=EchoMock(mode="fixture", fixtures=fixtures or {},
                                 fail_on=fail_on or set()),
                   checkpointer=checkpointer, run_id=run_id)


def checkpoints_dir(path: str | Path) -> Checkpointer:
    """JsonFileCheckpointer по пути из переменной окружения."""
    return JsonFileCheckpointer(path)
