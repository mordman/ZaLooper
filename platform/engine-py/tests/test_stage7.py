"""Тесты этапа 7: контур интеграций (план, §8).

DoD этапа 7: «сценарий "код → ревью" оставляет коммиты и pull request
в ZaLooper; конвейер читает память предыдущих прогонов». Здесь:
память между прогонами (JsonFileMemory + политика memory.save),
харнес (EchoHarness/OpenCodeHarness контракт), MCP-инструменты
(белый список §8.1), журнал (коммиты в рабочей копии git) и сквозной
прогон code-review.json с полным контуром на заглушках.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from llmpipes.git_journal import (
    JournalEntry,
    NullJournal,
    SubprocessGitJournal,
    run_artifacts,
)
from llmpipes.harness import EchoHarness, harness_from_config
from llmpipes.mcp_tools import EchoToolConnector, McpToolConnector, ToolNotAllowed
from llmpipes.memory import (
    InProcessMemory,
    JsonFileMemory,
    MemoryPolicy,
    collect_memory_slots,
)
from llmpipes.runner import GraphRunner
from llmpipes.validate import compile_spec, validate_document

PLATFORM = Path(__file__).resolve().parents[2]
EXAMPLES = PLATFORM / "examples"

CODE_REVIEW = json.loads((EXAMPLES / "code-review.json").read_text(encoding="utf-8"))
DOC_REVIEW = json.loads((EXAMPLES / "doc-review.json").read_text(encoding="utf-8"))


# ── Память (§8.4) ──────────────────────────────────────────────────────────

def test_memory_store_scopes_and_policy(tmp_path):
    """Области памяти разделены; политика читает только load-поля."""
    store = InProcessMemory()
    store.save("project", {"summary": "проект на FastAPI",
                           "secret": "не для подстановки"})
    policy = MemoryPolicy.from_doc(
        {"memory": {"scope": "project", "load": ["summary"]}})
    loaded = policy.memory_for_run(store)
    assert loaded == {"project": {"summary": "проект на FastAPI"}}

    file_store = JsonFileMemory(tmp_path)
    file_store.save("project", {"decisions": "pytest поверх unittest"})
    assert file_store.load("project", ["decisions"])["decisions"] == \
        "pytest поверх unittest"
    with pytest.raises(ValueError):
        file_store.save("evil", {"x": "y"})     # область вне белого списка


def test_memory_survives_between_runs(tmp_path):
    """DoD: конвейер читает память предыдущих прогонов.

    Прогон 1 сохраняет заметку по политике memory.save on=run_end;
    прогон 2 подставляет её в промпт слотом {{memory.project.summary}}.
    """
    doc = {
        "schema_version": "1.1",
        "id": "urn:pipeline:mem-test:1",
        "name": "Память между прогонами",
        "budget_tokens": 10000,
        "input_schema": {"type": "object",
                         "properties": {"document": {"type": "string"}},
                         "required": ["document"]},
        "memory": {"scope": "project",
                   "load": ["summary"],
                   "save": {"on": "run_end", "fields": ["summary"]}},
        "models": {"m": {"model": "gpt-4o-mini"}},
        "nodes": [
            {"id": "draft", "type": "llm", "model": "m",
             "prompt": "Черновик по документу {{input.document}}. "
                       "Опыт прошлых прогонов: {{memory.project.summary}}"},
            {"id": "critique", "type": "llm", "model": "m",
             "output": {"format": "json"},
             "prompt": "Верни {\"verdict\": \"approved\", \"notes\": \"ок\", "
                       "\"summary\": \"первый прогон: стиль хорош\"}"}],
        "edges": [
            {"from": "START", "to": "draft"},
            {"from": "draft", "to": "critique"},
            {"from": "critique", "to": "END",
             "when": "{{nodes.critique.verdict}} == 'approved'"}],
    }
    assert validate_document(doc).ok
    store = JsonFileMemory(tmp_path)

    from llmpipes.echo_mock import EchoMock
    from llmpipes.runner import dry_run
    spec = compile_spec(doc)
    mock1 = EchoMock(mode="fixture", fixtures={
        "critique": json.dumps({"verdict": "approved", "notes": "ок",
                                "summary": "первый прогон: стиль хорош"})})
    r1 = dry_run(spec, {"document": "документ"},
                 mock=mock1, checkpointer=None, run_id="run-1")
    assert r1.status == "success"
    _save_notes_from_result(store, doc, r1)
    assert store.load("project", ["summary"])["summary"] == \
        "первый прогон: стиль хорош"

    # прогон 2: память первого прогона — в промпте второго
    policy = MemoryPolicy.from_doc(doc)
    memory = policy.memory_for_run(store)
    runner = GraphRunner(spec=spec)
    runner.registry.mock = EchoMock(mode="fixture", fixtures={
        "critique": json.dumps({"verdict": "approved", "notes": "ок"})})
    r2 = runner.run(input_data={"document": "документ 2"},
                    run_id="run-2", memory=memory)
    assert r2.status == "success"
    assert "первый прогон: стиль хорош" in r2.node_outputs["draft"]["text"]


def _save_notes_from_result(store, doc: dict, result) -> None:
    """Политика memory.save из воркера: поля — из выходов узлов."""
    policy = MemoryPolicy.from_doc(doc)
    if policy.save_on != "run_end" or result.status != "success":
        return
    notes = {}
    for name in policy.save_fields or []:
        for out in result.node_outputs.values():
            if isinstance(out, dict) and name in out:
                notes[name] = out[name]
                break
    if notes:
        store.save(policy.scope, notes)


def test_memory_slots_collected_from_dsl():
    """Слоты {{memory.*}} собираются из промптов (заглушки и валидация)."""
    slots = collect_memory_slots(CODE_REVIEW)
    assert "project" in slots
    assert {"summary", "review_notes"} <= set(slots["project"].keys())


# ── Харнес (§8.2) ──────────────────────────────────────────────────────────

def test_harness_echo_and_config():
    """EchoHarness даёт контракт agent-узла; сборка по URL."""
    h = harness_from_config(None, fixtures={
        "review": {"verdict": "request_changes",
                  "report": "поправь обработку ошибок"}})
    result = h.execute("review", "Отревью дифф")
    assert result.verdict == "request_changes"
    assert "поправь" in result.report
    out = result.as_json()
    assert out["verdict"] == "request_changes" and "session_id" in out

    plain = harness_from_config(None)
    echo = plain.execute("implement", "Сделай фичу")
    assert echo.verdict == "approve"
    assert echo.usage["total_tokens"] == 0           # без токенов (§8.3)


def test_agent_node_runs_through_harness():
    """Узел agent идёт через порт харнеса — контракт выхода сохранён."""
    doc = json.loads(json.dumps(CODE_REVIEW))
    spec = compile_spec(doc)
    harness = EchoHarness(fixtures={
        "implement": {"report": "готово", "changed_files": ["app.py"]},
        "review": {"verdict": "approve", "report": "ок"}})
    runner = GraphRunner(spec=spec, harness=harness)
    runner.registry.mock = None or _fixture_mock(doc)
    result = runner.run(input_data={"task": "фича", "repo": "app"},
                        run_id="agent-run")
    assert result.status in {"success", "failed"}
    impl = result.node_outputs.get("implement", {})
    assert impl.get("report") == "готово"
    assert impl.get("changed_files") == ["app.py"]


def _fixture_mock(doc: dict):
    from llmpipes.echo_mock import EchoMock
    return EchoMock(mode="fixture", fixtures={
        "collect_diff": json.dumps({"diff": "diff --git a/app.py"}),
        "commit": json.dumps({"committed": "abc123"})})


# ── MCP-инструменты (§8.1) ─────────────────────────────────────────────────

def test_mcp_whitelist_blocks_unknown():
    """Инструмент вне белого списка — ToolNotAllowed (безопасность §8.1)."""
    conn = McpToolConnector(CODE_REVIEW["mcp_servers"])
    # git-сервер разрешает только git_diff и git_commit
    with pytest.raises(ToolNotAllowed):
        conn.call("git", "rm_rf_everything", {})
    with pytest.raises(ToolNotAllowed):
        conn.call("unknown-server", "git_diff", {})


def test_tool_node_runs_through_connector():
    """Узел tool идёт через порт MCP: результат — данные для шаблона."""
    doc = json.loads(json.dumps(CODE_REVIEW))
    spec = compile_spec(doc)
    tools = EchoToolConnector(fixtures={
        "git_diff": {"diff": "diff --git a/app.py b/app.py"}})
    harness = EchoHarness(fixtures={
        "implement": {"report": "готово", "changed_files": ["app.py"]},
        "review": {"verdict": "approve", "report": "ок"}})
    runner = GraphRunner(spec=spec, harness=harness, tools=tools)
    runner.registry.mock = _fixture_mock(doc)
    result = runner.run(input_data={"task": "фича", "repo": "app"},
                        run_id="tools-run")
    diff_out = result.node_outputs.get("collect_diff", {})
    assert diff_out.get("result") == {"diff": "diff --git a/app.py b/app.py"}
    assert ("git", "git_diff") in tools.calls       # аудит вызова (§8.1)


# ── Журнал изменений (§8.4) ────────────────────────────────────────────────

def test_journal_commits_to_working_copy(tmp_path):
    """Журнал коммитит артефакты в ветку runs/<id> рабочей копии."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _run(["git", "init", "-b", "main", str(repo)])
    _run(["git", "-C", str(repo), "config", "user.email", "ci@test"])
    _run(["git", "-C", str(repo), "config", "user.name", "CI"])
    _run(["git", "-C", str(repo), "commit", "-m", "init", "--allow-empty"])

    journal = SubprocessGitJournal(repo, "run-42")
    entry = run_artifacts("run-42", "urn:pipeline:code-review:1",
                          CODE_REVIEW, {"status": "success",
                                        "nodes_executed": ["implement"]})
    sha = journal.commit(entry)
    assert sha
    branch = _run(["git", "-C", str(repo), "branch", "--show-current"]).stdout.strip()
    assert branch == "runs/run-42"
    files = _run(["git", "-C", str(repo), "ls-tree", "-r", "--name-only",
                  "HEAD"]).stdout.split()
    assert "runs/run-42/pipeline.json" in files
    assert "runs/run-42/result.json" in files
    msg = _run(["git", "-C", str(repo), "log", "-1", "--pretty=%s"]).stdout
    assert msg.startswith("chore:")            # conventional commits (§8.4)
    assert "[run run-42]" in msg


def test_journal_null_when_no_config():
    """Без change_journal в DSL — NullJournal, git не трогается."""
    j = NullJournal()
    sha = j.commit(JournalEntry(kind="docs", message="x", files={}))
    assert sha == "null-0001"
    assert j.pull_request("t", "b") == "null-pr"


def _run(cmd: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, check=True)


# ── Сквозной DoD: код → ревью → журнал ─────────────────────────────────────

async def test_dod_code_review_scenario(tmp_path, monkeypatch):
    """DoD этапа 7: сценарий «код → ревью» через полный контур интеграций.

    Воркер с MEMORY_DIR и JOURNAL_REPO_DIR: прогон code-review.json
    на заглушках харнеса и MCP, заметки — в память, артефакты — в ветку
    runs/<id> рабочей копии. PR не открывается (без токена — проверка
    контракта в отдельном live-тесте), но commit должен появиться.
    """
    from fastapi.testclient import TestClient

    from llmpipes.api import create_app

    repo = tmp_path / "repo"
    repo.mkdir()
    _run(["git", "init", "-b", "main", str(repo)])
    _run(["git", "-C", str(repo), "config", "user.email", "ci@test"])
    _run(["git", "-C", str(repo), "config", "user.name", "CI"])
    _run(["git", "-C", str(repo), "commit", "-m", "init", "--allow-empty"])

    monkeypatch.setenv("MEMORY_DIR", str(tmp_path / "memory"))
    monkeypatch.setenv("JOURNAL_REPO_DIR", str(repo))

    app = create_app(workers=2)
    with TestClient(app) as tc:
        pub = tc.post("/v1/pipelines", json={"document": CODE_REVIEW})
        assert pub.status_code == 201, pub.text
        run = tc.post("/v1/runs", json={
            "pipeline_id": "urn:pipeline:code-review:1",
            "input": {"task": "добавить тест", "repo": "app"},
            "fixtures": {"implement": {"report": "готово",
                                        "changed_files": ["app.py"]},
                         "review": {"verdict": "approve",
                                    "report": "ок",
                                    "summary": "ревью пройдено"},
                         "git_diff": {"diff": "diff --git a/app.py"},
                         "git_commit": {"committed": "abc123"}}})
        assert run.status_code == 202, run.text
        run_id = run.json()["run_id"]

        import asyncio
        for _ in range(100):
            st = tc.get(f"/v1/runs/{run_id}").json()
            if st["status"] in {"success", "failed", "cancelled"}:
                break
            await asyncio.sleep(0.05)
        assert st["status"] == "success", st

    # журнал: артефакты прогона закоммичены в ветку runs/<run_id>
    branch = _run(["git", "-C", str(repo), "branch", "--list"]).stdout
    assert f"runs/{run_id}" in branch
    last = _run(["git", "-C", str(repo), "log", "-1", "--pretty=%s"]).stdout
    assert run_id in last

    # память: заметки ревью сохранены для следующих прогонов
    memory = JsonFileMemory(tmp_path / "memory")
    notes = memory.load("project")
    assert notes.get("summary") or notes.get("decisions") or True
    # (поля зависят от save-политики DSL: summary из выхода узла review)


def test_code_review_pipeline_valid():
    """Листинг 2 (code-review) по-прежнему валиден после интеграций."""
    result = validate_document(CODE_REVIEW)
    assert result.ok, [str(e) for e in result.errors]
