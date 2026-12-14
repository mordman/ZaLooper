"""Исполнитель графа для dry-run и визуального теста (план, §5.4, §8.3, §10.2).

Исполняет валидный PipelineSpec на EchoMock без обращения к провайдеру:
- последовательный проход по рёбрам от START, условные рёбра по `when`;
- петли (§5.4): счётчик — завершённые проходы тела петли; после исчерпания
  лимита ребро перестаёт выполняться — обходная ветка либо LoopLimitExceeded,
  тупик без маршрута к END — ошибка DeadEnd;
- события трассы (node_started / node_finished / edge_taken / loop_guard /
  run_finished) — та же структура, что у боевого движка, поэтому редактор
  подсвечивает узлы и в визуальном тесте, и в реальном прогоне.

Это ядро этапов 2–3 до подключения LangGraph: контрактная база для
эквивалентности движков (§7.2) и фундамент для чекпоинтов (§8.4).
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field

from .domain import Edge, PipelineSpec
from .echo_mock import EchoMock, ModelRegistry, ModelReply
from .templates import TEMPLATE_RE, SlotContext, resolve


class LoopLimitExceeded(RuntimeError):
    """Лимит итераций петли исчерпан (план, §5.4)."""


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

    def to_dict(self) -> dict:
        return {"status": self.status, "nodes_executed": self.nodes_executed,
                "node_outputs": self.node_outputs, "state": self.state}


@dataclass
class GraphRunner:
    """Пошаговый исполнитель: готовые узлы берутся из очереди готовности."""
    spec: PipelineSpec
    registry: ModelRegistry | None = None

    def __post_init__(self):
        if self.registry is None:
            self.registry = ModelRegistry.from_spec(self.spec)

    # ── Основной цикл (аналог листинга 4: читаем готовые узлы) ──
    def run(self, input_data: dict, memory: dict | None = None) -> RunResult:
        if memory is None:
            memory = self._mock_memory()   # визуальный тест: память пустыми заглушками
        ctx = SlotContext(input=input_data, nodes={}, state={}, memory=memory)
        result = RunResult(status="success")
        executed: set[str] = set()
        guard_fired = False

        # в очередь кладём рёбра; условие when проверяем при извлечении,
        # чтобы ребро к END с невыполненным условием не завершало прогон
        queue: list[Edge] = [e for e in self.spec.edges if e.frm == "START"]
        self._emit(result, "run_started", detail=f"pipeline={self.spec.id}")
        budget = self.spec.budget_tokens or 10**9
        spent = 0

        while queue:
            edge = queue.pop(0)
            if edge.when is not None and not self._condition_holds(edge.when, ctx):
                self._emit(result, "edge_skipped", node=edge.frm,
                           detail=f"-> {edge.to}: условие ложно")
                continue
            # петля (§5.4): счётчик равен числу завершённых проходов тела —
            # исполнений узла-источника ребра; после исчерпания лимита
            # ребро перестаёт выполняться
            if edge.is_loop:
                counter = (edge.loop or {}).get("counter", f"loop_{edge.frm}")
                limit = (edge.loop or {}).get("max_iterations", 1)
                passes = result.nodes_executed.count(edge.frm)
                ctx.state[counter] = passes
                if passes >= limit:
                    guard_fired = True
                    self._emit(result, "loop_guard", node=edge.frm,
                               detail=f"лимит {counter} исчерпан, ребро не выполняется")
                    continue
                self._emit(result, "loop_iteration", node=edge.frm,
                           detail=f"{counter}={passes}")
                # новая итерация: тело петли (включая потомков) исполняется заново
                executed.clear()
            self._emit(result, "edge_taken", node=edge.frm, detail=f"-> {edge.to}")
            if edge.to == "END":
                result.state = dict(ctx.state)
                self._emit(result, "run_finished", detail="END")
                return result
            node = self.spec.node(edge.to)
            if node is None:
                continue
            # повторный вход по обычному ребру — ромб сходится в один проход;
            # в петле executed.clear() разрешает телу исполниться заново
            if node.id in executed:
                continue

            reply = self._execute_node(node, ctx, result)
            executed.add(node.id)
            result.nodes_executed.append(node.id)
            spent += reply.usage.get("total_tokens", 0)
            ctx.state["tokens_spent"] = spent
            if spent > budget:
                result.status = "failed"
                result.error = "TokenBudgetExceeded"
                result.state = dict(ctx.state)
                self._emit(result, "run_finished", detail="бюджет токенов исчерпан")
                return result

            # маршрутизация: все исходящие рёбра; when фильтруется при извлечении
            queue.extend(self.spec.outgoing(node.id))

        # очередь пуста, END не достигнут: все условные ветви легли ложными —
        # тупик; если среди них была исчерпанная петля — LoopLimitExceeded (§5.4)
        result.state = dict(ctx.state)
        result.status = "failed"
        if guard_fired:
            result.error = "LoopLimitExceeded"
            self._emit(result, "run_finished",
                       detail="лимит петли исчерпан, обходной ветки нет")
        else:
            result.error = "DeadEnd"
            self._emit(result, "run_finished",
                       detail="тупик: условные рёбра не дали маршрута к END")
        return result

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
            reply = self.registry.gateway_for(node.model).complete(node.id, task)
            out = {"report": reply.text, "changed_files": [], "verdict": "approve"}
        elif node.type == "tool":
            payload = raw.get("payload")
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

def dry_run(spec: PipelineSpec, input_data: dict, mock=None) -> RunResult:
    """Прогон конвейера целиком на EchoMock (визуальный тест / CLI)."""
    runner = GraphRunner(spec=spec)
    if mock is not None:
        runner.registry.mock = mock
    return runner.run(input_data)


def run_dry(doc: dict, input_data: dict, fixtures: dict | None = None) -> RunResult:
    """Валидация + исполнение документа DSL одним вызовом (CLI и тесты).

    fixtures — сценарные ответы узлов для EchoMock: детерминированные
    прогоны в CI без траты токенов (план, §6 и §8.3).
    """
    from .validate import compile_spec, validate_document
    result = validate_document(doc)
    if not result.ok:
        raise ValueError("документ не прошёл валидацию: " + "; ".join(str(e) for e in result.errors))
    mock = EchoMock(mode="fixture", fixtures=fixtures or {})
    return dry_run(compile_spec(doc), input_data, mock=mock)


def format_events(events: list[TraceEvent]) -> str:
    """Человекочитаемая трасса для CLI."""
    return "\n".join(f"  {ev}" for ev in events)
