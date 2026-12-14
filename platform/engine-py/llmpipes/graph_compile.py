"""Компиляция DSL в LangGraph StateGraph — боевой путь исполнения (план, §7.2).

Тот же JSON-DSL исполняется двумя способами:
  - GraphRunner (runner.py) — собственное ядро dry-run и визуального теста;
  - compile_to_langgraph — компиляция в langgraph.graph.StateGraph с теми же
    семантиками: условные рёбра `when`, петли с max_iterations (§5.4),
    бюджет токенов, события трассы.

Эквивалентность (§7.2) фиксируется контрактными тестами: одинаковые DSL
и фикстуры дают одинаковые статусы, последовательности узлов, состояния
и типы событий у обоих исполнителей.

Чекпоинты (§8.4): при подключении Checkpointer (MemorySaver, SqliteSaver,
PostgresSaver) LangGraph сохраняет состояние между суперстепами; сбойный
прогон возобновляется по тому же thread_id без повторения готовых узлов —
контракт тот же, что у ядра (test_checkpoints.py).
"""
from __future__ import annotations

import json
import operator
from collections.abc import Callable
from typing import Annotated, TypedDict

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph

from .domain import Edge, PipelineSpec
from .echo_mock import EchoMock, ModelRegistry, ModelReply
from .runner import GraphRunner, RunResult, TraceEvent
from .templates import SlotContext, resolve

MARK_END = "_mark_end"   # синтетический узел: фиксирует достижимость END
SOURCE_START = "_run_start"  # синтетический узел: события рёбер из START


def _merge(left: dict, right: dict) -> dict:
    return {**left, **right}


class GraphState(TypedDict):
    """Каналы состояния LangGraph — зеркало контекста ядра (§7.2)."""
    input: dict
    memory: dict
    nodes: Annotated[dict, _merge]          # выходы узлов: {{nodes.<id>.*}}
    state: Annotated[dict, _merge]          # счётчики петель, tokens_spent
    nodes_executed: Annotated[list, operator.add]
    events: Annotated[list, operator.add]   # события трассы (dict)
    budget_spent: Annotated[int, operator.add]
    status: str                             # success | failed (стоп-кран)
    error: str | None
    end_reached: bool


def _ctx_from(state: dict) -> SlotContext:
    return SlotContext(input=state["input"], nodes=state["nodes"],
                       state=state["state"], memory=state["memory"])


def _decide_edges(edges: list[Edge], view: dict) -> list[tuple[Edge, bool, str, str]]:
    """Решение по рёбрам в порядке DSL: (ребро, исполнено ли, цель, причина).

    Семантика ядра (§5.4): сначала проверяется условие `when`, затем защита
    петли — счётчик равен числу исполнений узла-источника, после исчерпания
    лимита ребро не выполняется. END ведёт в MARK_END. Причина
    ('condition' | 'loop' | 'ok') отличает отклон по условию от лимита петли.
    """
    decisions: list[tuple[Edge, bool, str, str]] = []
    ctx = _ctx_from(view)
    for edge in edges:
        target = MARK_END if edge.to == "END" else edge.to
        # порядок единый с ядром: сначала условие, затем защита петли (§7.2)
        if edge.when is not None and not GraphRunner._condition_holds(edge.when, ctx):
            decisions.append((edge, False, target, "condition"))
        elif edge.is_loop:
            limit = (edge.loop or {}).get("max_iterations", 1)
            passes = view["nodes_executed"].count(edge.frm)
            decisions.append((edge, passes < limit, target, "loop"))
        else:
            decisions.append((edge, True, target, "ok"))
    return decisions


def _edge_events(decisions, view) -> list[dict]:
    """События рёбер в порядке ядра: loop_iteration/loop_guard при исполнении
    петли (счётчик пишется только если условие петли выполнено),
    edge_skipped при ложном условии, edge_taken иначе."""
    events: list[dict] = []
    for edge, taken, target, reason in decisions:
        label = "END" if edge.to == "END" else edge.to
        if reason == "loop":
            counter = (edge.loop or {}).get("counter", f"loop_{edge.frm}")
            passes = view["nodes_executed"].count(edge.frm)
            view["state"] = {**view["state"], counter: passes}
            if taken:
                events.append({"type": "loop_iteration", "node": edge.frm,
                               "detail": f"{counter}={passes}", "data": {}})
                events.append({"type": "edge_taken", "node": edge.frm,
                               "detail": f"-> {label}", "data": {}})
            else:
                events.append({"type": "loop_guard", "node": edge.frm,
                               "detail": f"лимит {counter} исчерпан, ребро не выполняется",
                               "data": {}})
        elif not taken:
            events.append({"type": "edge_skipped", "node": edge.frm,
                           "detail": f"-> {label}: условие ложно", "data": {}})
        else:
            events.append({"type": "edge_taken", "node": edge.frm,
                           "detail": f"-> {label}", "data": {}})
    return events


def compile_to_langgraph(spec: PipelineSpec, registry: ModelRegistry | None = None,
                         checkpointer: BaseCheckpointSaver | None = None):
    """Скомпилировать PipelineSpec в исполняемый LangGraph.

    registry позволяет подменить шлюз (EchoMock с фикстурами в CI,
    боевой ILLMGateway на этапе 5); checkpointer включает чекпоинты §8.4.
    """
    if registry is None:
        registry = ModelRegistry.from_spec(spec)
    budget = spec.budget_tokens or 10**9

    def make_node_fn(node) -> Callable[[dict], dict]:
        def fn(s: dict) -> dict:
            if s["status"] == "failed":      # стоп-кран: бюджет исчерпан
                return {}
            events: list[dict] = [
                {"type": "node_started", "node": node.id,
                 "detail": node.type, "data": {}}]
            ctx = _ctx_from(s)
            raw = node.raw
            if node.type == "llm":
                prompt = resolve(raw.get("prompt", ""), ctx)
                output_format = (raw.get("output") or {}).get("format", "text")
                reply = registry.gateway_for(node.model).complete(
                    node.id, prompt, output_format)
                out = reply.as_json() if output_format == "json" else {"text": reply.text}
            elif node.type == "agent":
                task = resolve(raw.get("task", ""), ctx)
                reply = registry.gateway_for(node.model).complete(node.id, task)
                out = {"report": reply.text, "changed_files": [], "verdict": "approve"}
            elif node.type == "tool":
                payload = raw.get("payload")
                out = {"tool": raw.get("tool"), "payload": payload, "result": "ok"}
                mock = registry.mock if registry else None
                if mock is not None and node.id in mock.fixtures:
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
            else:
                out = {"stub": node.type}
                reply = ModelReply(text=node.type, usage={})
            events.append({"type": "node_finished", "node": node.id,
                           "detail": f"keys={sorted(out)}", "data": {}})

            spent = s["budget_spent"] + reply.usage.get("total_tokens", 0)
            # как в ядре: бюджет проверяется до маршрутизации — событий
            # рёбер у исчерпавшего бюджет узла нет
            if spent > budget:
                return {"nodes": {node.id: out}, "nodes_executed": [node.id],
                        "events": events,
                        "budget_spent": reply.usage.get("total_tokens", 0),
                        "state": {"tokens_spent": spent},
                        "status": "failed", "error": "TokenBudgetExceeded"}
            executed_now = s["nodes_executed"] + [node.id]
            # представление состояния после узла — для событий рёбер;
            # маршрутизатор примет то же решение по тем же данным
            view = {"input": s["input"], "memory": s["memory"],
                    "nodes": {**s["nodes"], node.id: out},
                    "state": {**s["state"], "tokens_spent": spent},
                    "nodes_executed": executed_now}
            decisions = _decide_edges(spec.outgoing(node.id), view)
            events.extend(_edge_events(decisions, view))
            update: dict = {"nodes": {node.id: out}, "nodes_executed": [node.id],
                            "events": events,
                            "budget_spent": reply.usage.get("total_tokens", 0)}
            new_state = {"tokens_spent": spent}
            for edge, _taken, _target, reason in decisions:
                if edge.is_loop and reason == "loop":
                    counter = (edge.loop or {}).get("counter", f"loop_{edge.frm}")
                    new_state[counter] = executed_now.count(edge.frm)
            update["state"] = new_state
            return update
        return fn

    graph = StateGraph(GraphState)

    # синтетический старт: события run_started и рёбер из START
    def start_fn(s: dict) -> dict:
        events = [{"type": "run_started", "node": None,
                   "detail": f"pipeline={spec.id}", "data": {}}]
        view = {"input": s["input"], "memory": s["memory"],
                "nodes": s["nodes"], "state": s["state"],
                "nodes_executed": s["nodes_executed"]}
        events.extend(_edge_events(_decide_edges(spec.outgoing("START"), view), view))
        return {"events": events}

    graph.add_node(SOURCE_START, start_fn)
    graph.add_edge(START, SOURCE_START)

    for node in spec.nodes:
        graph.add_node(node.id, make_node_fn(node))

    def make_router(src: str) -> Callable[[dict], list[str]]:
        def router(s: dict) -> list[str]:
            if s["status"] == "failed":
                return []
            decisions = _decide_edges(spec.outgoing(src), s)
            return [target for _edge, taken, target, _reason in decisions
                    if taken]
        return router

    graph.add_conditional_edges(SOURCE_START, make_router("START"))
    for node in spec.nodes:
        if spec.outgoing(node.id):
            graph.add_conditional_edges(node.id, make_router(node.id))
        # узел без исходящих рёбер: ветка завершается (DeadEnd фиксирует обёртка)

    def mark_end_fn(s: dict) -> dict:
        return {"end_reached": True}

    graph.add_node(MARK_END, mark_end_fn)
    graph.add_edge(MARK_END, END)
    return graph.compile(checkpointer=checkpointer)


# ── Точка входа: прогон на LangGraph с результатом как у ядра ──────────────

def run_langgraph(spec: PipelineSpec, input_data: dict | None = None, *,
                  mock: EchoMock | None = None,
                  checkpointer: BaseCheckpointSaver | None = None,
                  thread_id: str = "run",
                  resume: bool = False) -> RunResult:
    """Прогон DSL на LangGraph; RunResult совместим с GraphRunner.

    resume=True продолжает прерванный прогон того же thread_id из
    чекпоинта LangGraph (§8.4): готовые узлы не повторяются.
    """
    registry = ModelRegistry.from_spec(spec)
    if mock is not None:
        registry.mock = mock
    app = compile_to_langgraph(spec, registry=registry, checkpointer=checkpointer)
    config = {"configurable": {"thread_id": thread_id}}

    try:
        if resume:
            final = app.invoke(None, config)
        else:
            final = app.invoke({
                "input": dict(input_data or {}),
                "memory": GraphRunner(spec)._mock_memory(),
                "nodes": {}, "state": {}, "nodes_executed": [], "events": [],
                "budget_spent": 0, "status": "success", "error": None,
                "end_reached": False,
            }, config)
    except Exception as exc:  # noqa: BLE001 — барьер сбоя узла (§8.4)
        return _crashed_result(app, config, thread_id, exc)

    result = RunResult(status=final.get("status", "success"),
                       error=final.get("error"),
                       nodes_executed=list(final.get("nodes_executed", [])),
                       node_outputs=dict(final.get("nodes", {})),
                       state=dict(final.get("state", {})),
                       events=[TraceEvent(**ev) for ev in final.get("events", [])],
                       run_id=thread_id, resumed=resume)
    if result.status == "failed":
        result.events.append(TraceEvent(type="run_finished",
                                        detail="бюджет токенов исчерпан"))
        return result
    if final.get("end_reached"):
        result.events.append(TraceEvent(type="run_finished", detail="END"))
        return result
    # END не достигнут: тупик или исчерпанная петля (§5.4)
    result.status = "failed"
    if any(ev.type == "loop_guard" for ev in result.events):
        result.error = "LoopLimitExceeded"
        result.events.append(TraceEvent(
            type="run_finished", detail="лимит петли исчерпан, обходной ветки нет"))
    else:
        result.error = "DeadEnd"
        result.events.append(TraceEvent(
            type="run_finished", detail="тупик: условные рёбра не дали маршрута к END"))
    return result


def _crashed_result(app, config, thread_id: str, exc: Exception) -> RunResult:
    """Провальный итог сбоя узла: события — из последнего чекпоинта."""
    events: list[dict] = []
    nodes_executed: list[str] = []
    state: dict = {}
    nodes: dict = {}
    if config is not None and app.checkpointer is not None:
        snapshot = app.get_state(config)
        if snapshot is not None and snapshot.values:
            values = snapshot.values
            events = list(values.get("events", []))
            nodes_executed = list(values.get("nodes_executed", []))
            state = dict(values.get("state", {}))
            nodes = dict(values.get("nodes", {}))
    crashed = _crashed_node(exc)
    result = RunResult(status="failed", error=f"NodeCrash:{crashed}",
                       events=[TraceEvent(**ev) for ev in events],
                       nodes_executed=nodes_executed, node_outputs=nodes,
                       state=state, run_id=thread_id, resumed=False)
    result.events.append(TraceEvent(type="node_failed", node=crashed,
                                    detail=str(exc)[:160]))
    result.events.append(TraceEvent(
        type="run_finished", detail="сбой узла; возобновление по чекпоинту"))
    return result


def _crashed_node(exc: Exception) -> str:
    """Извлечь id упавшего узла из сообщения EchoMock."""
    text = str(exc)
    if "узла" in text:
        tail = text.split("узла", 1)[1].strip()
        return tail.split()[0].strip(".,;:!")
    return "unknown"


__all__ = [
    "MARK_END",
    "SOURCE_START",
    "GraphState",
    "compile_to_langgraph",
    "run_langgraph",
]
