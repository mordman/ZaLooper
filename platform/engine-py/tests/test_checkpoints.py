"""Тесты чекпоинтов и возобновления после сбоя (план, §8.4, DoD этапа 3).

Сценарий DoD: «конвейер с петлёй исполняется на моках без токенов
и возобновляется после сбоя». Проверяется: снимок после каждого узла,
сбой узла (NodeCrash) и исчерпание бюджета оставляют возобновимый снимок,
продолжение не повторяет готовые узлы, счётчики петель и потраченные
токены переживают перезапуск, изменившаяся схема отклоняется.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from llmpipes.checkpoints import Checkpoint, JsonFileCheckpointer, MemoryCheckpointer
from llmpipes.dryrun import main as dryrun_main
from llmpipes.echo_mock import EchoMock, ModelReply
from llmpipes.runner import GraphRunner, dry_run
from llmpipes.validate import compile_spec

PLATFORM = Path(__file__).resolve().parents[2]
EXAMPLES = PLATFORM / "examples"


def load(name: str) -> dict:
    return json.loads((EXAMPLES / name).read_text(encoding="utf-8"))


DOC_REVIEW = load("doc-review.json")
INPUT = load("doc-review.input.json")

NEEDS_FIX = json.dumps({"verdict": "needs_fix", "notes": "поправь"})
APPROVED = json.dumps({"verdict": "approved", "notes": "ок"})


class ScenarioMock(EchoMock):
    """Критика отвечает по сценарию вердиктов; заданный вызов узла падает.

    fail_call — пара (id узла, номер вызова): так эмулируется сбой
    в середине петли (второй проход по fix), а не только на первом узле.
    """

    def __init__(self, verdicts: list[str],
                 fail_call: tuple[str, int] | None = None):
        super().__init__(mode="fixture", fixtures={})
        self.verdicts = list(verdicts)
        self.fail_call = fail_call
        self.counts: dict[str, int] = {}

    def complete(self, node_id: str, prompt: str, output_format: str = "text",
                 model: str = "echo") -> ModelReply:
        self.calls.append(node_id)
        n = self.counts.get(node_id, 0) + 1
        self.counts[node_id] = n
        if self.fail_call == (node_id, n):
            raise RuntimeError(f"эмулированный сбой: узел {node_id}, вызов {n}")
        if node_id == "critique":
            return ModelReply(text=self.verdicts.pop(0), usage={"total_tokens": 0})
        return ModelReply(text=prompt, usage={"total_tokens": 0})


# ── Снимки и хранилища ──────────────────────────────────────────────────────

def test_checkpoint_saved_after_each_node():
    spec = compile_spec(DOC_REVIEW)
    cp = MemoryCheckpointer()
    dry_run(spec, INPUT, mock=EchoMock(mode="fixture", fixtures={
        "critique": APPROVED}), checkpointer=cp, run_id="r1")
    saved = cp.runs["r1"]
    assert saved.status == "success"
    assert saved.pipeline_id == spec.id
    assert saved.nodes_executed == ["draft", "critique"]
    assert saved.queue == []            # END достигнут, очередь пуста
    assert saved.edges_fingerprint      # слепок рёбер заполнен


def test_json_file_checkpointer_roundtrip(tmp_path):
    store = JsonFileCheckpointer(tmp_path)
    cp = Checkpoint(run_id="demo", pipeline_id="p", edges_fingerprint="abc",
                    status="running", error=None, input={"x": 1}, memory={},
                    nodes={"draft": {"text": "ok"}}, state={"iterations": 2},
                    nodes_executed=["draft"], executed=["draft"],
                    queue=[1, 0], events=[{"type": "run_started", "node": None,
                                           "detail": "p", "data": {}}],
                    guard_fired=True)
    store.save(cp)
    assert (tmp_path / "demo.json").exists()
    assert store.runs() == ["demo"]
    restored = store.load("demo")
    assert restored == cp
    assert store.load("missing") is None


def test_json_file_checkpointer_sanitizes_run_id(tmp_path):
    store = JsonFileCheckpointer(tmp_path)
    cp = Checkpoint(run_id="../../etc/passwd", pipeline_id="p",
                    edges_fingerprint="f", status="running", error=None,
                    input={}, memory={}, nodes={}, state={},
                    nodes_executed=[], executed=[], queue=[], events=[])
    store.save(cp)
    assert not (tmp_path / "demo.json").exists()
    files = list(tmp_path.glob("*.json"))
    assert len(files) == 1 and "/" not in files[0].stem


# ── Сбой узла и возобновление ───────────────────────────────────────────────

def test_node_crash_saves_resumable_checkpoint():
    """Сбой узла фиксируется в снимке: ребро к упавшему узлу возвращено
    в голову очереди, готовые узлы не потеряны."""
    spec = compile_spec(DOC_REVIEW)
    cp = MemoryCheckpointer()
    mock = EchoMock(mode="fixture", fixtures={"critique": NEEDS_FIX},
                    fail_on={"fix"})
    result = dry_run(spec, INPUT, mock=mock, checkpointer=cp, run_id="r1")

    assert result.status == "failed"
    assert result.error == "NodeCrash:fix"
    assert result.nodes_executed == ["draft", "critique"]  # fix не завершён
    types = [e.type for e in result.events]
    assert "node_failed" in types and types[-1] == "run_finished"

    saved = cp.runs["r1"]
    assert saved.status == "failed"
    assert saved.nodes == {"draft": result.node_outputs["draft"],
                           "critique": result.node_outputs["critique"]}
    assert saved.executed == ["critique", "draft"]
    fix_edge = next(i for i, e in enumerate(spec.edges)
                    if e.frm == "critique" and e.to == "fix")
    # в очереди только ведущее к упавшему узлу ребро: critique→END уже
    # оценено и отклонено при завершении critique (вычисление у источника)
    assert saved.queue == [fix_edge]


def test_resume_after_crash_completes_without_replay():
    """Возобновление доводит конвейер до END; готовые узлы не повторяются."""
    spec = compile_spec(DOC_REVIEW)
    cp = MemoryCheckpointer()
    mock1 = EchoMock(mode="fixture", fixtures={"critique": NEEDS_FIX},
                     fail_on={"fix"})
    r1 = dry_run(spec, INPUT, mock=mock1, checkpointer=cp, run_id="r1")
    assert r1.error == "NodeCrash:fix"

    mock2 = EchoMock(mode="fixture", fixtures={"critique": APPROVED})
    r2 = dry_run(spec, INPUT, mock=mock2, checkpointer=cp, resume_run_id="r1")

    assert r2.status == "success"
    assert r2.resumed and r2.run_id == "r1"
    # fix дорабатывает, петля уходит на второй проход, критика одобряет
    assert r2.nodes_executed == ["draft", "critique", "fix", "draft", "critique"]
    assert r2.state["iterations"] == 1
    # при восстановлении повторно исполняются только fix и потомки —
    # draft и critique первого прохода взяты из снимка
    assert mock2.calls == ["fix", "draft", "critique"]
    types = [e.type for e in r2.events]
    assert types[0] == "run_started"      # трасса непрерывна: начало из 1-го прогона
    assert "run_resumed" in types and types[-1] == "run_finished"


def test_crash_mid_loop_preserves_counters():
    """Сбой на втором проходе петли: счётчик iterations переживает снимок
    и продолжает расти, а не стартует заново."""
    spec = compile_spec(DOC_REVIEW)
    cp = MemoryCheckpointer()
    # критика дважды требует доработки, fix падает на втором вызове
    mock1 = ScenarioMock(verdicts=[NEEDS_FIX, NEEDS_FIX], fail_call=("fix", 2))
    r1 = dry_run(spec, INPUT, mock=mock1, checkpointer=cp, run_id="mid")
    assert r1.error == "NodeCrash:fix"
    assert r1.nodes_executed == ["draft", "critique", "fix", "draft", "critique"]
    assert r1.state["iterations"] == 1

    mock2 = ScenarioMock(verdicts=[APPROVED])
    r2 = dry_run(spec, INPUT, mock=mock2, checkpointer=cp, resume_run_id="mid")
    assert r2.status == "success"
    # счётчик продолжился с сохранённого значения: 1 -> 2
    assert r2.state["iterations"] == 2
    assert r2.nodes_executed == ["draft", "critique", "fix", "draft",
                                 "critique", "fix", "draft", "critique"]


def test_resume_rejects_changed_schema():
    """Изменившаяся схема конвейера — небезопасное продолжение: отказ."""
    spec = compile_spec(DOC_REVIEW)
    cp = MemoryCheckpointer()
    dry_run(spec, INPUT, mock=EchoMock(mode="fixture", fixtures={
        "critique": APPROVED}), checkpointer=cp, run_id="r1")

    changed = json.loads(json.dumps(DOC_REVIEW))
    changed["nodes"].append({"id": "polish", "type": "llm",
                             "model": "author-strong", "prompt": "Финальная правка"})
    changed["edges"].append({"from": "critique", "to": "polish"})
    spec2 = compile_spec(changed)
    runner = GraphRunner(spec=spec2, checkpointer=cp)
    with pytest.raises(ValueError, match="несовместим"):
        runner.run(resume_run_id="r1")


def test_resume_rejects_old_checkpoint_format():
    """Чекпоинт старого формата (рёбра без оценки) не возобновляется."""
    spec = compile_spec(DOC_REVIEW)
    cp = MemoryCheckpointer()
    dry_run(spec, INPUT, mock=EchoMock(mode="fixture", fixtures={
        "critique": NEEDS_FIX, }), checkpointer=cp, run_id="old")
    cp.runs["old"].version = 1          # симуляция формата v1
    runner = GraphRunner(spec=spec, checkpointer=cp)
    with pytest.raises(ValueError, match="формате"):
        runner.run(resume_run_id="old")


def test_resume_completed_run_short_circuits():
    """Успешно завершённый прогон при возобновлении не исполняется заново."""
    spec = compile_spec(DOC_REVIEW)
    cp = MemoryCheckpointer()
    dry_run(spec, INPUT, mock=EchoMock(mode="fixture", fixtures={
        "critique": APPROVED}), checkpointer=cp, run_id="done")

    mock2 = EchoMock(mode="fixture", fixtures={"critique": APPROVED})
    r2 = dry_run(spec, INPUT, mock=mock2, checkpointer=cp, resume_run_id="done")
    assert r2.status == "success" and r2.resumed
    assert mock2.calls == []              # ни одного вызова модели
    assert r2.nodes_executed == ["draft", "critique"]


# ── Бюджет и возобновление ──────────────────────────────────────────────────

def test_budget_checkpoint_resume_with_raised_budget():
    """Исчерпание бюджета оставляет снимок; прогон продолжается после
    повышения бюджета — уже потраченные токены учтены."""
    tight = json.loads(json.dumps(DOC_REVIEW))
    tight["budget_tokens"] = 1
    spec_tight = compile_spec(tight)
    cp = MemoryCheckpointer()

    class CostlyMock(EchoMock):
        def complete(self, node_id, prompt, output_format="text", model="echo"):
            self.calls.append(node_id)
            return ModelReply(text=prompt, usage={"total_tokens": 5000})

    r1 = dry_run(spec_tight, INPUT, mock=CostlyMock(), checkpointer=cp,
                 run_id="budget")
    assert r1.error == "TokenBudgetExceeded"
    assert r1.nodes_executed == ["draft"]

    raised = json.loads(json.dumps(DOC_REVIEW))
    raised["budget_tokens"] = 10**9          # рёбра не менялись — снимок совместим
    spec_raised = compile_spec(raised)
    r2 = dry_run(spec_raised, INPUT, mock=EchoMock(mode="fixture", fixtures={
        "critique": APPROVED}), checkpointer=cp, resume_run_id="budget")
    assert r2.status == "success"
    assert r2.nodes_executed == ["draft", "critique"]
    assert r2.state["tokens_spent"] == 5000  # расход пережил перезапуск


# ── CLI: сбой и возобновление ───────────────────────────────────────────────

def test_cli_crash_then_resume(tmp_path, capsys):
    """Полный сеанс CLI: сбой узла с чекпоинтом, затем --resume до успеха."""
    pipeline = tmp_path / "p.json"
    pipeline.write_text(json.dumps(DOC_REVIEW, ensure_ascii=False),
                        encoding="utf-8")
    inp = tmp_path / "in.json"
    inp.write_text(json.dumps({"document": "x"}), encoding="utf-8")
    fx_bad = tmp_path / "bad.json"
    fx_bad.write_text(json.dumps({"critique": NEEDS_FIX}), encoding="utf-8")
    fx_ok = tmp_path / "ok.json"
    fx_ok.write_text(json.dumps({"critique": APPROVED}), encoding="utf-8")
    cpdir = tmp_path / "checkpoints"

    rc1 = dryrun_main([str(pipeline), str(inp), "--fixtures", str(fx_bad),
                       "--checkpoints", str(cpdir), "--run-id", "demo",
                       "--fail-on", "fix"])
    out1 = capsys.readouterr().out
    assert rc1 == 1
    assert "NodeCrash:fix" in out1
    assert "Возобновление: " in out1 and "--resume demo" in out1
    assert (cpdir / "demo.json").exists()

    rc2 = dryrun_main([str(pipeline), "--checkpoints", str(cpdir),
                       "--resume", "demo", "--fixtures", str(fx_ok)])
    out2 = capsys.readouterr().out
    assert rc2 == 0
    assert "Статус: success" in out2
    assert "demo" in out2 and "возобновлён" in out2
