"""Тесты ядра dry-run: EchoMock, шаблоны, исполнитель графа (этапы 2–3).

DoD этапа 3 дорожной карты: «конвейер с петлёй исполняется на моках
без токенов и возобновляется после сбоя». Здесь проверяется исполнение
doc-review.json целиком: условные вердикты, петля с лимитом, бюджет,
события трассы и нулевые токены на EchoMock.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from llmpipes.dryrun import main as dryrun_main
from llmpipes.echo_mock import EchoMock, ModelReply
from llmpipes.runner import dry_run, run_dry
from llmpipes.templates import SlotContext, UnknownSlotError, resolve
from llmpipes.validate import compile_spec

PLATFORM = Path(__file__).resolve().parents[2]
EXAMPLES = PLATFORM / "examples"


def load(name: str) -> dict:
    return json.loads((EXAMPLES / name).read_text(encoding="utf-8"))


DOC_REVIEW = load("doc-review.json")
CODE_REVIEW = load("code-review.json")


# ── Шаблоны ─────────────────────────────────────────────────────────────────

def test_resolve_input_and_nodes():
    ctx = SlotContext(input={"document": "Текст"},
                      nodes={"draft": {"text": "Черновик"}},
                      state={"iterations": 1}, memory={})
    out = resolve("{{input.document}} | {{nodes.draft.text}} | {{state.iterations}}", ctx)
    assert out == "Текст | Черновик | 1"


def test_resolve_memory_scope():
    ctx = SlotContext(input={}, nodes={}, state={},
                      memory={"project": {"summary": "Соглашения проекта"}})
    assert resolve("Память: {{memory.project.summary}}", ctx) == "Память: Соглашения проекта"


def test_resolve_json_value():
    ctx = SlotContext(input={"doc": {"a": 1}}, nodes={}, state={}, memory={})
    assert "a" in resolve("{{input.doc}}", ctx)


def test_unknown_slot_raises():
    ctx = SlotContext(input={}, nodes={}, state={}, memory={})
    with pytest.raises(UnknownSlotError):
        resolve("{{input.missing}}", ctx)


# ── EchoMock ────────────────────────────────────────────────────────────────

def test_echo_mock_zero_tokens():
    mock = EchoMock(mode="echo")
    reply = mock.complete("draft", "Промпт", "text")
    assert reply.text == "Промпт"
    assert reply.usage["total_tokens"] == 0


def test_echo_mock_fixture_mode():
    mock = EchoMock(mode="fixture", fixtures={"critique": '{"verdict": "approved"}'})
    reply = mock.complete("critique", "любой промпт", "json")
    assert reply.as_json()["verdict"] == "approved"


def test_echo_mock_emulated_failure():
    mock = EchoMock(fail_on={"fix"})
    with pytest.raises(RuntimeError):
        mock.complete("fix", "x")


# ── Исполнение doc-review на моках ─────────────────────────────────────────

def test_doc_review_runs_on_mocks_without_tokens():
    """DoD этапа 3: конвейер с петлёй исполняется на моках без токенов."""
    spec = compile_spec(DOC_REVIEW)
    input_data = load("doc-review.input.json")
    result = dry_run(spec, input_data, mock=EchoMock(mode="fixture", fixtures={
        "critique": json.dumps({"verdict": "approved", "notes": "ок"}),
    }))
    assert result.status == "success"
    assert result.nodes_executed == ["draft", "critique"]
    assert result.state["tokens_spent"] == 0  # ни одного токена
    types = [e.type for e in result.events]
    assert types[0] == "run_started" and types[-1] == "run_finished"
    assert "node_started" in types and "edge_taken" in types


def test_doc_review_loop_takes_fix_branch():
    """Вердикт needs_fix направляет в fix и петлю к draft — итерация 1."""
    spec = compile_spec(DOC_REVIEW)
    verdicts = iter([json.dumps({"verdict": "needs_fix", "notes": "поправь"}),
                     json.dumps({"verdict": "approved", "notes": "ок"})])

    class SequenceMock(EchoMock):
        def complete(self, node_id, prompt, output_format="text", model="echo"):
            self.calls.append(node_id)
            if node_id == "critique":
                text = next(verdicts)
                return ModelReply(text=text, usage={"total_tokens": 0})
            return ModelReply(text=prompt, usage={"total_tokens": 0})

    result = dry_run(spec, load("doc-review.input.json"), mock=SequenceMock())
    assert result.status == "success"
    assert result.nodes_executed == ["draft", "critique", "fix", "draft", "critique"]
    assert result.state["iterations"] == 1  # одна итерация петли
    loop_events = [e for e in result.events if e.type == "loop_iteration"]
    assert len(loop_events) == 1


def test_doc_review_loop_limit_stops():
    """Лимит max_iterations=3 исчерпан: ребро петли перестаёт выполняться,
    обходной ветки нет — прогон завершается ошибкой LoopLimitExceeded (§5.4)."""
    spec = compile_spec(DOC_REVIEW)
    mock = EchoMock(mode="fixture", fixtures={
        "critique": json.dumps({"verdict": "needs_fix", "notes": "ещё"}),
    })
    result = dry_run(spec, load("doc-review.input.json"), mock=mock)
    assert result.status == "failed"
    assert result.error == "LoopLimitExceeded"
    assert result.state["iterations"] == 3   # завершённые проходы тела петли
    assert "loop_guard" in [e.type for e in result.events]
    # узел fix вошёл ровно 3 раза — 4-го прохода лимит уже не даёт
    assert result.nodes_executed.count("fix") == 3
    assert result.nodes_executed[-1] == "fix"


def test_budget_exceeded_fails_run():
    doc = dict(DOC_REVIEW)
    doc["budget_tokens"] = 1  # любой вызов превышает бюджет
    from llmpipes.validate import validate_document
    assert validate_document(doc).ok
    spec2 = compile_spec(doc)
    class CostlyMock(EchoMock):
        def complete(self, node_id, prompt, output_format="text", model="echo"):
            self.calls.append(node_id)
            return ModelReply(text=prompt, usage={"total_tokens": 5000})

    result = dry_run(spec2, load("doc-review.input.json"), mock=CostlyMock())
    assert result.status == "failed" and result.error == "TokenBudgetExceeded"


def test_code_review_runs_on_mocks():
    """Сценарий разработки (§2.2) тоже исполняется на моках от START до END."""
    spec = compile_spec(CODE_REVIEW)
    input_data = {"task": "добавь валидацию", "repo": "platform"}
    result = dry_run(spec, input_data, mock=EchoMock(mode="fixture", fixtures={
        "collect_diff": json.dumps({"diff": "+42 строки"}),
    }))
    assert result.status == "success"
    for nid in ("implement", "collect_diff", "review", "commit"):
        assert nid in result.nodes_executed, f"узел {nid} не исполнен"


def test_run_dry_validates_first():
    bad = {"schema_version": "1.1"}  # неполный документ
    with pytest.raises(ValueError):
        run_dry(bad, {})


def test_run_dry_with_fixtures():
    """run_dry с fixtures даёт детерминированный прогон в CI без токенов."""
    result = run_dry(DOC_REVIEW, {"document": "x"},
                     fixtures={"critique": json.dumps({"verdict": "approved", "notes": "ок"})})
    assert result.status == "success"
    assert result.nodes_executed == ["draft", "critique"]


# ── CLI ─────────────────────────────────────────────────────────────────────

def test_dryrun_cli(tmp_path, capsys):
    pipeline = tmp_path / "p.json"
    pipeline.write_text(json.dumps(DOC_REVIEW, ensure_ascii=False), encoding="utf-8")
    inp = tmp_path / "in.json"
    inp.write_text(json.dumps({"document": "x"}), encoding="utf-8")
    fx = tmp_path / "fx.json"
    fx.write_text(json.dumps({"critique": json.dumps({"verdict": "approved", "notes": "ок"})}),
                  encoding="utf-8")
    rc = dryrun_main([str(pipeline), str(inp), "--fixtures", str(fx)])
    captured = capsys.readouterr()
    assert rc == 0
    assert "Статус: success" in captured.out
    assert "Трасса:" in captured.out


def test_dryrun_cli_dead_end_without_fixtures(tmp_path, capsys):
    """Без фикстур EchoMock эхом отвечает без вердикта — обе ветви ложны,
    тупик честно отражается кодом 1 и ошибкой DeadEnd."""
    pipeline = tmp_path / "p.json"
    pipeline.write_text(json.dumps(DOC_REVIEW, ensure_ascii=False), encoding="utf-8")
    inp = tmp_path / "in.json"
    inp.write_text(json.dumps({"document": "x"}), encoding="utf-8")
    rc = dryrun_main([str(pipeline), str(inp)])
    assert rc == 1
    assert "DeadEnd" in capsys.readouterr().out


def test_dryrun_cli_exit_code_on_failure(tmp_path, capsys):
    """Вердикт needs_fix зацикливает до исчерпания лимита — LoopLimitExceeded."""
    pipeline = tmp_path / "p.json"
    pipeline.write_text(json.dumps(DOC_REVIEW, ensure_ascii=False), encoding="utf-8")
    inp = tmp_path / "in.json"
    inp.write_text(json.dumps({"document": "x"}), encoding="utf-8")
    fx = tmp_path / "fx.json"
    fx.write_text(json.dumps({"critique": json.dumps({"verdict": "needs_fix", "notes": "ещё"})}),
                  encoding="utf-8")
    rc = dryrun_main([str(pipeline), str(inp), "--fixtures", str(fx)])
    assert rc == 1
    assert "LoopLimitExceeded" in capsys.readouterr().out
