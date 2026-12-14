"""Исполнитель графа для dry-run и визуального теста (план, §5.4, §8.3, §10.2).

Исполняет валидный PipelineSpec на EchoMock без обращения к провайдеру:
- последовательный проход по рёбрам от START; исходящие рёбра узла
  оцениваются в момент его завершения (_take_edges): условие `when` и
  лимит петли — единый момент вычисления с LangGraph-компиляцией (§7.2),
  трассы движков совпадают;
- петли (§5.4): счётчик — завершённые проходы тела петли; после исчерпания
  лимита ребро перестаёт выполняться — обходная ветка либо LoopLimitExceeded,
  тупик без маршрута к END — ошибка DeadEnd;
- чекпоинты (§8.4): снимок после каждого узла; сбой узла (NodeCrash) и
  исчерпание бюджета токенов сохраняют снимок с оценёнными рёбрами,
  и прогон возобновляется с места сбоя без повторения готовых узлов;
- события трассы (run_started / node_started / node_finished / edge_taken /
  edge_skipped / loop_iteration / loop_guard / node_failed / run_resumed /
  run_finished) — та же структура, что у боевого движка, поэтому редактор
  подсвечивает узлы и в визуальном тесте, и в реальном прогоне.

Это контрактная база эквивалентности движков (§7.2) и ядро, поверх которого
работает LangGraph-компиляция (graph_compile.py) с боевыми шлюзами.
"""
from __future__ import annotations

import hashlib
import json
import re
import uuid
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, field

from .checkpoints import Checkpoint, Checkpointer
from .domain import Edge, PipelineSpec
from .echo_mock import EchoMock, ModelRegistry, ModelReply
from .harness import HarnessGateway
from .mcp_tools import ToolConnector
from .templates import TEMPLATE_RE, SlotContext, resolve


class LoopLimitExceeded(RuntimeError):
    """Лимит итераций петли исчерпан (план, §5.4)."""


def edges_fingerprint(spec: PipelineSpec) -> str:
    """Слепок рёбер конвейера: изменилась схема — чекпоинты несовместимы."""
    payload = json.dumps(
        [[e.frm, e.to, e.when, e.loop] for e in spec.edges],
        ensure_ascii=False, sort_keys=True)
    return hashlib.sha1(payload.encode()).hexdigest()[:12]


@dataclass
class TraceEvent:
    """Событие трассы: единый формат для визуального теста и боевых прогонов."""
    type: str
    node: str | None = None
    detail: str | None = None
    data: dict = field(default_factory=dict)

    def __str__(self) -> str:
        loc = f" node={self.node}" if self.node else ""
        det = f" detail={self.detail}" if self.detail else ""
        return f"{self.type}{loc}{det}"


@dataclass
class RunResult:
    """Итог прогона: финальное состояние, счётчики и события."""
    status: str                      # success | failed
    nodes_executed: list[str] = field(default_factory=list)
    node_outputs: dict = field(default_factory=dict)
    state: dict = field(default_factory=dict)
    events: list[TraceEvent] = field(default_factory=list)
    error: str | None = None
    run_id: str = ""                 # ключ чекпоинта (§8.4)
    resumed: bool = False            # True, если прогон продолжен из снимка

    def to_dict(self) -> dict:
        return {"status": self.status, "run_id": self.run_id,
                "nodes_executed": self.nodes_executed,
                "node_outputs": self.node_outputs, "state": self.state}


@dataclass
class GraphRunner:
    """Пошаговый исполнитель: готовые узлы берутся из очереди готовности."""
    spec: PipelineSpec
    registry: ModelRegistry | None = None
    checkpointer: Checkpointer | None = None
    cancel_check: Callable[[], bool] | None = None   # кооперативная отмена (§9.2)
    harness: HarnessGateway | None = None   # узлы agent (§8.2, этап 7)
    tools: ToolConnector | None = None       # узлы tool MCP (§8.1, этап 7)

    def __post_init__(self):
        if self.registry is None:
            self.registry = ModelRegistry.from_spec(self.spec)
        # индексы рёбер по идентичности объекта — сериализация очереди
        # в чекпоинт (структурно равные рёбра не смешиваются)
        self._edge_pos = {id(e): i for i, e in enumerate(self.spec.edges)}

    # ── Основной цикл (аналог листинга 4: читаем готовые узлы) ──
    def run(self, input_data: dict | None = None, memory: dict | None = None,
            run_id: str | None = None,
            resume_run_id: str | None = None) -> RunResult:
        """Прогон целиком; с resume_run_id — продолжение из чекпоинта (§8.4)."""
        if resume_run_id is not None:
            return self._resume(resume_run_id)

        if input_data is None:
            raise ValueError("для нового прогона нужен input_data")
        if memory is None:
            memory = self._mock_memory()   # визуальный тест: память пустыми заглушками
        ctx = SlotContext(input=deepcopy(dict(input_data)), nodes={}, state={},
                          memory=memory)
        result = RunResult(status="success", run_id=run_id or uuid.uuid4().hex[:12])
        self._emit(result, "run_started",
                   detail=f"pipeline={self.spec.id} run={result.run_id}")
        queue = self._take_edges("START", ctx, result, executed=set())
        return self._loop(ctx, result, executed=set(), queue=queue,
                          spent=0, input_data=dict(input_data), memory=memory)

    def _resume(self, run_id: str) -> RunResult:
        """Восстановление прогона из чекпоинта: сверка схемы, затем цикл."""
        if self.checkpointer is None:
            raise ValueError("возобновление требует checkpointer")
        cp = self.checkpointer.load(run_id)
        if cp is None:
            raise KeyError(f"чекпоинт прогона {run_id!r} не найден")
        fp = edges_fingerprint(self.spec)
        if cp.pipeline_id != self.spec.id or cp.edges_fingerprint != fp:
            raise ValueError(
                f"чекпоинт {cp.run_id} несовместим со схемой конвейера: "
                f"чекпоинт {cp.pipeline_id}/{cp.edges_fingerprint}, "
                f"сейчас {self.spec.id}/{fp}")
        if cp.version != Checkpoint.VERSION:
            raise ValueError(
                f"чекпоинт {cp.run_id} записан в формате v{cp.version} "
                f"(актуален v{Checkpoint.VERSION}) — перезапустите прогон")
        ctx = SlotContext(input=cp.input, nodes=cp.nodes, state=cp.state,
                          memory=cp.memory)
        result = RunResult(status="success", run_id=cp.run_id, resumed=True,
                           nodes_executed=list(cp.nodes_executed),
                           node_outputs=dict(cp.nodes),
                           events=[TraceEvent(**ev) for ev in cp.events])
        if cp.status == "success":
            # завершённый успехом прогон не исполняется заново
            result.state = dict(cp.state)
            self._emit(result, "run_finished", detail="прогон уже завершён (успех)")
            return result
        self._emit(result, "run_resumed",
                   detail=f"восстановлено узлов: {len(cp.nodes)}, "
                          f"в очереди рёбер: {len(cp.queue)}")
        return self._loop(ctx, result, executed=set(cp.executed),
                          queue=[self.spec.edges[i] for i in cp.queue],
                          spent=int(cp.state.get("tokens_spent", 0)),
                          input_data=cp.input, memory=cp.memory)

    def _take_edges(self, src: str, ctx: SlotContext, result: RunResult,
                    executed: set[str], emit: bool = True) -> list[Edge]:
        """Оценить исходящие рёбра узла-источника (§5.4): события и отбор.

        Условие `when` и лимит петли вычисляются в момент завершения
        источника — тот же момент, что у LangGraph-компиляции (§7.2),
        поэтому трассы обоих движков совпадают. Ссылка условия на ещё
        не исполненный узел даёт пустое значение (условие ложно).

        петля: счётчик равен числу завершённых проходов тела — исполнений
        узла-источника ребра; после исчерпания лимита ребро не выполняется;
        новая итерация сбрасывает executed — тело исполняется заново.
        emit=False — «тихая» оценка для чекпоинта при исчерпании бюджета:
        решения фиксируются без событий трассы.
        """
        taken: list[Edge] = []
        for edge in self.spec.outgoing(src):
            # порядок как в ядре до §7.2: сначала условие, затем защита петли
            if edge.when is not None and not self._condition_holds(edge.when, ctx):
                if emit:
                    self._emit(result, "edge_skipped", node=edge.frm,
                               detail=f"-> {edge.to}: условие ложно")
                continue
            if edge.is_loop:
                counter = (edge.loop or {}).get("counter", f"loop_{edge.frm}")
                limit = (edge.loop or {}).get("max_iterations", 1)
                passes = result.nodes_executed.count(edge.frm)
                ctx.state[counter] = passes
                if passes >= limit:
                    if emit:
                        self._emit(result, "loop_guard", node=edge.frm,
                                   detail=f"лимит {counter} исчерпан, ребро не выполняется")
                    continue
                if emit:
                    self._emit(result, "loop_iteration", node=edge.frm,
                               detail=f"{counter}={passes}")
                executed.clear()
            if emit:
                self._emit(result, "edge_taken", node=edge.frm,
                           detail=f"-> {edge.to}")
            taken.append(edge)
        return taken

    # ── Цикл исполнения: общий для нового прогона и возобновления ──
    def _loop(self, ctx: SlotContext, result: RunResult, executed: set[str],
              queue: list[Edge], spent: int,
              input_data: dict, memory: dict) -> RunResult:
        budget = self.spec.budget_tokens or 10**9
        # рёбра в очереди уже оценены при завершении источника (_take_edges):
        # условие when и лимит петли вычислены, в очереди только исполненные
        while queue:
            edge = queue.pop(0)
            if edge.to == "END":
                result.state = dict(ctx.state)
                self._emit(result, "run_finished", detail="END")
                self._snapshot(result, ctx, executed, queue,
                               input_data, memory)
                return result
            node = self.spec.node(edge.to)
            if node is None:
                continue
            # повторный вход по обычному ребру — ромб сходится в один проход;
            # в петле executed.clear() разрешает телу исполниться заново
            if node.id in executed:
                continue

            # кооперативная отмена (§9.2): флаг поднят — прогон завершается
            # статусом cancelled с возобновимым чекпоинтом (§8.4)
            if self.cancel_check is not None and self.cancel_check():
                result.status = "cancelled"
                result.error = "Cancelled"
                result.state = dict(ctx.state)
                self._emit(result, "run_cancelled",
                           detail=f"отмена запрошена перед узлом {node.id}")
                self._emit(result, "run_finished",
                           detail="прогон отменён; возобновим по чекпоинту")
                self._snapshot(result, ctx, executed, [edge] + queue,
                               input_data, memory)
                return result

            # барьер сбоя: любое исключение узла должно оставить возобновимый
            # чекпоинт, а не уронить весь прогон (§8.4)
            try:
                reply = self._execute_node(node, ctx, result)
            except Exception as exc:  # noqa: BLE001
                result.status = "failed"
                result.error = f"NodeCrash:{node.id}"
                result.state = dict(ctx.state)
                self._emit(result, "node_failed", node=node.id,
                           detail=str(exc)[:160])
                self._emit(result, "run_finished",
                           detail=f"сбой узла {node.id}; прогон возобновим по чекпоинту")
                self._snapshot(result, ctx, executed, [edge] + queue,
                               input_data, memory)
                return result

            executed.add(node.id)
            result.nodes_executed.append(node.id)
            spent += reply.usage.get("total_tokens", 0)
            ctx.state["tokens_spent"] = spent
            if spent > budget:
                result.status = "failed"
                result.error = "TokenBudgetExceeded"
                result.state = dict(ctx.state)
                self._emit(result, "run_finished", detail="бюджет токенов исчерпан")
                # исходящие рёбра узла ещё не оценены — оцениваем «тихо»,
                # без событий трассы, но с решениями для возобновления
                pending = self._take_edges(node.id, ctx, result, executed,
                                           emit=False)
                self._snapshot(result, ctx, executed, pending + queue,
                               input_data, memory)
                return result

            # маршрутизация: оценка исходящих рёбер при завершении узла (§7.2)
            queue.extend(self._take_edges(node.id, ctx, result, executed))
            self._snapshot(result, ctx, executed, queue,
                           input_data, memory)

        # очередь пуста, END не достигнут: все условные ветви легли ложными —
        # тупик; если среди них была исчерпанная петля — LoopLimitExceeded (§5.4)
        result.state = dict(ctx.state)
        result.status = "failed"
        if any(ev.type == "loop_guard" for ev in result.events):
            result.error = "LoopLimitExceeded"
            self._emit(result, "run_finished",
                       detail="лимит петли исчерпан, обходной ветки нет")
        else:
            result.error = "DeadEnd"
            self._emit(result, "run_finished",
                       detail="тупик: условные рёбра не дали маршрута к END")
        self._snapshot(result, ctx, executed, queue,
                       input_data, memory)
        return result

    def _snapshot(self, result: RunResult, ctx: SlotContext, executed: set[str],
                  queue: list[Edge], input_data: dict,
                  memory: dict) -> None:
        """Сохранить чекпоинт прогона (§8.4), если хранилище подключено."""
        if self.checkpointer is None:
            return
        self.checkpointer.save(Checkpoint(
            run_id=result.run_id,
            pipeline_id=self.spec.id,
            edges_fingerprint=edges_fingerprint(self.spec),
            status=result.status,
            error=result.error,
            input=deepcopy(input_data),
            memory=deepcopy(memory),
            nodes=deepcopy(ctx.nodes),
            state=deepcopy(ctx.state),
            nodes_executed=list(result.nodes_executed),
            executed=sorted(executed),
            queue=[self._edge_pos[id(e)] for e in queue],
            events=[{"type": ev.type, "node": ev.node, "detail": ev.detail,
                     "data": ev.data} for ev in result.events],
            guard_fired=any(ev.type == "loop_guard" for ev in result.events),
        ))

    def _mock_memory(self) -> dict:
        """Пустые заглушки для всех {{memory.*}} узлов — визуальный тест без БД."""
        mem: dict = {}
        for node in self.spec.nodes:
            for text in (node.raw.get("prompt"), node.raw.get("task"),
                         node.raw.get("payload"), node.raw.get("items")):
                if not isinstance(text, str):
                    continue
                for m in TEMPLATE_RE.finditer(text):
                    if m.group(1) != "memory":
                        continue
                    cur = mem
                    parts = m.group(2).split(".")
                    for part in parts[:-1]:
                        cur = cur.setdefault(part, {})
                    cur.setdefault(parts[-1], "")
        return mem

    # ── Шаги ──
    def _execute_node(self, node, ctx: SlotContext, result: RunResult) -> ModelReply:
        self._emit(result, "node_started", node=node.id, detail=node.type)
        raw = node.raw
        if node.type == "llm":
            prompt = resolve(raw.get("prompt", ""), ctx)
            output_format = (raw.get("output") or {}).get("format", "text")
            reply = self.registry.gateway_for(node.model).complete(
                node.id, prompt, output_format)
            out = reply.as_json() if output_format == "json" else {"text": reply.text}
        elif node.type == "agent":
            task = resolve(raw.get("task", ""), ctx)
            if self.harness is not None:
                # боевой контур §8.2: OpenCode-сайдкар или его заглушка
                hr = self.harness.execute(node.id, task,
                                          session=raw.get("session", "new"),
                                          tools=raw.get("tools"),
                                          model=node.model)
                out = hr.as_json()
                reply = ModelReply(text=hr.report, usage=hr.usage)
            else:
                # до этапа 7 и в тестах: заглушка исполнителя, контракт
                # выхода узла agent тот же (§7.2)
                reply = self.registry.gateway_for(node.model).complete(node.id, task)
                out = {"report": reply.text, "changed_files": [], "verdict": "approve"}
        elif node.type == "tool":
            payload = raw.get("payload")
            if self.tools is not None:
                # боевой контур §8.1: MCP-инструмент из белого списка DSL
                tr = self.tools.call(raw.get("server", ""),
                                     raw.get("tool", node.id), payload)
                out = tr.as_json()
                reply = ModelReply(text=json.dumps(tr.value, ensure_ascii=False)
                                  if isinstance(tr.value, (dict, list)) else str(tr.value),
                                  usage={})
                if not tr.ok:
                    raise RuntimeError(f"MCP {raw.get('server')}.{raw.get('tool')}: {tr.error}")
            else:
                out = {"tool": raw.get("tool"), "payload": payload, "result": "ok"}
                mock = self.registry.mock if self.registry else None
                if mock is not None and node.id in mock.fixtures:
                    # фикстура заменяет результат инструмента — для контрактных тестов
                    try:
                        out.update(json.loads(mock.fixtures[node.id]))
                    except json.JSONDecodeError:
                        out["result"] = mock.fixtures[node.id]
                reply = ModelReply(text="ok", usage={})
        elif node.type == "reduce":
            out = {"strategy": raw["strategy"], "value": "reduced"}
            reply = ModelReply(text="reduced", usage={})
        elif node.type == "router":
            value = resolve(raw.get("expr", ""), ctx)
            out = {"value": value}
            reply = ModelReply(text=value, usage={})
        else:  # map и human — каркас, полный смысл на этапах 3 и 5
            out = {"stub": node.type}
            reply = ModelReply(text=node.type, usage={})
        ctx.nodes[node.id] = out
        result.node_outputs[node.id] = out
        self._emit(result, "node_finished", node=node.id, detail=f"keys={sorted(out)}")
        return reply

    @staticmethod
    def _condition_holds(when: str, ctx: SlotContext) -> bool:
        """`{{nodes.x.field}} == 'value'` — та же семантика, что в CONDITION_RE."""
        m = re.match(r"\{\{\s*nodes\.([a-z0-9_]+)\.([a-z0-9_]+)\s*\}\}\s*==\s*'([^']*)'",
                     when.strip())
        if not m:
            return False
        try:
            actual = ctx.nodes.get(m.group(1), {}).get(m.group(2))
        except AttributeError:
            actual = None
        return str(actual) == m.group(3)

    @staticmethod
    def _emit(result: RunResult, type_: str, node: str | None = None,
              detail: str | None = None) -> None:
        result.events.append(TraceEvent(type=type_, node=node, detail=detail))


# ── Точка входа dry-run ─────────────────────────────────────────────────────

def dry_run(spec: PipelineSpec, input_data: dict, mock=None,
            checkpointer: Checkpointer | None = None,
            run_id: str | None = None,
            resume_run_id: str | None = None) -> RunResult:
    """Прогон конвейера целиком на EchoMock (визуальный тест / CLI)."""
    runner = GraphRunner(spec=spec, checkpointer=checkpointer)
    if mock is not None:
        runner.registry.mock = mock
    return runner.run(input_data, run_id=run_id, resume_run_id=resume_run_id)


def run_dry(doc: dict, input_data: dict | None, fixtures: dict | None = None,
            checkpointer: Checkpointer | None = None,
            run_id: str | None = None,
            resume_run_id: str | None = None,
            fail_on: set[str] | None = None) -> RunResult:
    """Валидация + исполнение документа DSL одним вызовом (CLI и тесты).

    fixtures — сценарные ответы узлов для EchoMock, fail_on — эмуляция сбоя
    узла: детерминированные прогоны в CI без траты токенов и проверка
    возобновления по чекпоинтам (план, §6 и §8.3–8.4).
    """
    from .validate import compile_spec, validate_document
    result = validate_document(doc)
    if not result.ok:
        raise ValueError("документ не прошёл валидацию: " + "; ".join(str(e) for e in result.errors))
    mock = EchoMock(mode="fixture", fixtures=fixtures or {}, fail_on=fail_on or set())
    return dry_run(compile_spec(doc), input_data, mock=mock,
                   checkpointer=checkpointer, run_id=run_id,
                   resume_run_id=resume_run_id)


def format_events(events: list[TraceEvent]) -> str:
    """Человекочитаемая трасса для CLI."""
    return "\n".join(f"  {ev}" for ev in events)
