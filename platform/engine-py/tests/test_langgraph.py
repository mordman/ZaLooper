"""Контрактные тесты эквивалентности: ядро dry-run и LangGraph (§7.2, этап 3).

Один и тот же DSL исполняется обоими движками платформы; фикстуры EchoMock
дают детерминированные сценарии: одобрение, петля доработки, исчерпание
лимита, тупик, бюджет, сбой узла и возобновление из чекпоинта LangGraph.
Оба листинга из плана (doc-review и code-review) дают идентичные трассы:
условные рёбра взаимоисключающие, поэтому суперстепи всегда по одному узлу;
у обоих движков единый момент вычисления рёбер — при завершении
узла-источника (§5.4, §7.2).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from langgraph.checkpoint.memory import MemorySaver

from llmpipes.echo_mock import EchoMock, ModelReply
from llmpipes.graph_compile import compile_to_langgraph, run_langgraph
from llmpipes.runner import dry_run
from llmpipes.validate import compile_spec

PLATFORM = Path(__file__).resolve().parents[2]
EXAMPLES = PLATFORM / "examples"


def load(name: str) -> dict:
    return json.loads((EXAMPLES / name).read_text(encoding="utf-8"))


DOC_REVIEW = load("doc-review.json")
CODE_REVIEW = load("code-review.json")
INPUT = load("doc-review.input.json")

NEEDS_FIX = json.dumps({"verdict": "needs_fix", "notes": "поправь"})
APPROVED = json.dumps({"verdict": "approved", "notes": "ок"})


class ScenarioMock(EchoMock):
    """Критика отвечает по сценарию вердиктов (как в test_checkpoints)."""

    def __init__(self, verdicts: list[str]):
        super().__init__(mode="fixture", fixtures={})
        self.verdicts = list(verdicts)

    def complete(self, node_id: str, prompt: str, output_format: str = "text",
                 model: str = "echo") -> ModelReply:
        self.calls.append(node_id)
        if node_id == "critique":
            return ModelReply(text=self.verdicts.pop(0), usage={"total_tokens": 0})
        return ModelReply(text=prompt, usage={"total_tokens": 0})


# ── Эквивалентность: doc-review (последовательная трасса) ───────────────────

def test_equivalence_doc_review_approved():
    """Одобрение с первого прохода: оба движка дают идентичную трассу."""
    spec = compile_spec(DOC_REVIEW)
    kern = dry_run(spec, INPUT, mock=EchoMock(mode="fixture",
                                              fixtures={"critique": APPROVED}))
    lg = run_langgraph(spec, INPUT, mock=EchoMock(mode="fixture",
                                                  fixtures={"critique": APPROVED}))
    assert lg.status == kern.status == "success"
    assert lg.nodes_executed == kern.nodes_executed == ["draft", "critique"]
    assert lg.state == kern.state
    assert [e.type for e in lg.events] == [e.type for e in kern.events]


def test_equivalence_doc_review_loop():
    """Вердикт needs_fix уводит в петлю — одинаковые узлы, счётчик и трасса."""
    spec = compile_spec(DOC_REVIEW)
    kern = dry_run(spec, INPUT, mock=ScenarioMock([NEEDS_FIX, APPROVED]))
    lg = run_langgraph(spec, INPUT, mock=ScenarioMock([NEEDS_FIX, APPROVED]))
    assert kern.status == lg.status == "success"
    assert lg.nodes_executed == kern.nodes_executed == [
        "draft", "critique", "fix", "draft", "critique"]
    assert lg.state["iterations"] == kern.state["iterations"] == 1
    assert [e.type for e in lg.events] == [e.type for e in kern.events]


def test_equivalence_doc_review_loop_limit():
    """Лимит max_iterations=3 исчерпан — LoopLimitExceeded у обоих движков."""
    spec = compile_spec(DOC_REVIEW)
    fixtures = {"critique": NEEDS_FIX}
    kern = dry_run(spec, INPUT, mock=EchoMock(mode="fixture", fixtures=fixtures))
    lg = run_langgraph(spec, INPUT, mock=EchoMock(mode="fixture", fixtures=fixtures))
    assert kern.status == lg.status == "failed"
    assert kern.error == lg.error == "LoopLimitExceeded"
    assert lg.nodes_executed == kern.nodes_executed
    assert lg.state["iterations"] == kern.state["iterations"] == 3
    assert lg.nodes_executed.count("fix") == kern.nodes_executed.count("fix") == 3
    assert [e.type for e in lg.events] == [e.type for e in kern.events]


def test_equivalence_doc_review_dead_end():
    """Без фикстур эхо-ответ без вердикта — тупик DeadEnd у обоих."""
    spec = compile_spec(DOC_REVIEW)
    kern = dry_run(spec, INPUT)
    lg = run_langgraph(spec, INPUT)
    assert kern.status == lg.status == "failed"
    assert kern.error == lg.error == "DeadEnd"
    assert lg.nodes_executed == kern.nodes_executed
    assert [e.type for e in lg.events] == [e.type for e in kern.events]


def test_equivalence_doc_review_budget():
    """Бюджет исчерпан на первом узле — у узла нет событий рёбер (как в ядре)."""
    doc = json.loads(json.dumps(DOC_REVIEW))
    doc["budget_tokens"] = 1
    spec = compile_spec(doc)

    class CostlyMock(EchoMock):
        def complete(self, node_id, prompt, output_format="text", model="echo"):
            self.calls.append(node_id)
            return ModelReply(text=prompt, usage={"total_tokens": 5000})

    kern = dry_run(spec, INPUT, mock=CostlyMock())
    lg = run_langgraph(spec, INPUT, mock=CostlyMock())
    assert kern.status == lg.status == "failed"
    assert kern.error == lg.error == "TokenBudgetExceeded"
    assert lg.nodes_executed == kern.nodes_executed == ["draft"]
    assert [e.type for e in lg.events] == [e.type for e in kern.events]


# ── Эквивалентность: code-review (листинг 2) ─────────────────────

def test_equivalence_code_review_rounds():
    """Ревью одобряет с первого раза: вердикт approve ведёт в коммит,
    условная петля request_changes отклоняется — трассы движков идентичны."""
    spec = compile_spec(CODE_REVIEW)
    input_data = {"task": "добавь валидацию", "repo": "platform"}
    fixtures = {"collect_diff": json.dumps({"diff": "+42 строки"})}
    kern = dry_run(spec, input_data, mock=EchoMock(mode="fixture",
                                                   fixtures=fixtures))
    lg = run_langgraph(spec, input_data, mock=EchoMock(mode="fixture",
                                                       fixtures=fixtures))
    assert kern.status == lg.status == "success"
    assert lg.nodes_executed == kern.nodes_executed == [
        "implement", "collect_diff", "review", "commit"]
    assert lg.state == kern.state
    assert [e.type for e in lg.events] == [e.type for e in kern.events]


# ── Чекпоинты LangGraph: сбой и возобновление (§8.4) ────────────────────────

def test_langgraph_crash_and_resume():
    """Сбой узла фиксируется из чекпоинта; resume по тому же thread_id
    продолжает без повторения готовых узлов — контракт как у ядра."""
    spec = compile_spec(DOC_REVIEW)
    saver = MemorySaver()
    mock1 = EchoMock(mode="fixture", fixtures={"critique": NEEDS_FIX},
                     fail_on={"fix"})
    r1 = run_langgraph(spec, INPUT, mock=mock1, checkpointer=saver,
                       thread_id="t-crash")
    assert r1.status == "failed"
    assert r1.error == "NodeCrash:fix"
    assert r1.nodes_executed == ["draft", "critique"]   # fix не завершён
    types = [e.type for e in r1.events]
    assert "node_failed" in types and types[-1] == "run_finished"

    mock2 = EchoMock(mode="fixture", fixtures={"critique": APPROVED})
    r2 = run_langgraph(spec, mock=mock2, checkpointer=saver,
                       thread_id="t-crash", resume=True)
    assert r2.status == "success"
    assert r2.nodes_executed == ["draft", "critique", "fix",
                                 "draft", "critique"]
    assert r2.state["iterations"] == 1
    # готовые узлы не повторяются — исполняются только fix и потомки
    assert mock2.calls == ["fix", "draft", "critique"]


def test_compile_to_langgraph_builds_graph():
    """Компиляция даёт граф со всеми DSL-узлами и исполняется через invoke."""
    spec = compile_spec(DOC_REVIEW)
    app = compile_to_langgraph(spec)
    graph_nodes = set(app.get_graph().nodes)
    for node in spec.nodes:
        assert node.id in graph_nodes
    assert app.invoke({
        "input": dict(INPUT), "memory": {}, "nodes": {}, "state": {},
        "nodes_executed": [], "events": [], "budget_spent": 0,
        "status": "success", "error": None, "end_reached": False,
    }, {"configurable": {"thread_id": "raw"}})["budget_spent"] == 0
