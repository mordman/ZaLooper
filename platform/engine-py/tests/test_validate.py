"""Тесты валидатора DSL (этап 1 дорожной карты).

Каждый код ошибки из domain.ErrorCode покрыт тестом; оба примера из
examples/ обязаны проходить валидацию — это контракт между схемой,
валидатором и документом (листинги 1 и 2 плана).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from llmpipes.domain import ErrorCode
from llmpipes.validate import compile_spec, validate_document

PLATFORM = Path(__file__).resolve().parents[2]
SCHEMA_PATH = PLATFORM / "schemas" / "pipeline.schema.json"
EXAMPLES = PLATFORM / "examples"
SCHEMA = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def load(name: str) -> dict:
    return json.loads((EXAMPLES / name).read_text(encoding="utf-8"))


def codes(result) -> set[str]:
    return {e.code.value for e in result.errors}


# ── Контракт: примеры из плана валидны ──────────────────────────────────────

@pytest.mark.parametrize("name", ["doc-review.json", "code-review.json"])
def test_examples_are_valid(name):
    result = validate_document(load(name), SCHEMA)
    assert result.ok, [str(e) for e in result.errors]


def test_schema_is_valid_draft2020():
    import jsonschema
    jsonschema.Draft202012Validator.check_schema(SCHEMA)
    # каждый тип узла из таблицы 5 плана описан в схеме
    for t in ("llm", "map", "reduce", "router", "tool", "human", "agent"):
        assert f"{t}Node" in SCHEMA["$defs"], f"в схеме нет типа {t}"


# ── База: минимальный валидный документ ─────────────────────────────────────

def minimal_doc() -> dict:
    return {
        "schema_version": "1.1",
        "id": "urn:pipeline:test:1",
        "name": "Минимальный",
        "input_schema": {"type": "object",
                        "properties": {"document": {"type": "string"}}},
        "models": {"author-strong": {"model": "gpt-4o"}},
        "nodes": [
            {"id": "draft", "type": "llm", "model": "author-strong",
             "prompt": "Ответь: {{input.document}}"},
        ],
        "edges": [
            {"from": "START", "to": "draft"},
            {"from": "draft", "to": "END"},
        ],
    }


def validate_ok(doc: dict) -> bool:
    return validate_document(doc, SCHEMA).ok


def first_error(doc: dict):
    r = validate_document(doc, SCHEMA)
    assert not r.ok, "ожидалась ошибка валидации"
    return r.errors[0]


# ── Схема ───────────────────────────────────────────────────────────────────

def test_schema_rejects_unknown_type():
    doc = minimal_doc()
    doc["nodes"][0]["type"] = "unknown-type"
    assert "schema" in codes(validate_document(doc, SCHEMA))


def test_schema_requires_loop_limit():
    doc = minimal_doc()
    doc["edges"].append({"from": "draft", "to": "draft", "loop": {"counter": "i"}})
    assert "schema" in codes(validate_document(doc, SCHEMA))


def test_schema_rejects_bad_version():
    doc = minimal_doc()
    doc["schema_version"] = "1.0"
    assert "schema" in codes(validate_document(doc, SCHEMA))


# ── Граф ────────────────────────────────────────────────────────────────────

def test_dup_node():
    doc = minimal_doc()
    doc["nodes"].append(dict(doc["nodes"][0]))
    assert first_error(doc).code is ErrorCode.DUP_NODE


def test_unknown_node_in_edge():
    doc = minimal_doc()
    doc["edges"][0] = {"from": "START", "to": "ghost"}
    assert first_error(doc).code is ErrorCode.UNKNOWN_NODE


def test_no_start():
    doc = minimal_doc()
    doc["edges"] = [{"from": "draft", "to": "END"}]
    assert first_error(doc).code is ErrorCode.NO_START


def test_no_end_reachable():
    doc = minimal_doc()
    doc["edges"] = [{"from": "START", "to": "draft"}]
    assert first_error(doc).code is ErrorCode.NO_END


def test_unreachable_node():
    doc = minimal_doc()
    doc["nodes"].append({"id": "orphan", "type": "reduce", "strategy": "concat"})
    assert first_error(doc).code is ErrorCode.UNREACHABLE


def test_loop_without_limit_is_rejected_by_schema():
    doc = minimal_doc()
    doc["nodes"].append({"id": "fix", "type": "llm", "model": "author-strong",
                         "prompt": "правки"})
    doc["edges"] = [
        {"from": "START", "to": "draft"},
        {"from": "draft", "to": "fix"},
        {"from": "fix", "to": "draft", "loop": {}},
        {"from": "draft", "to": "END"},
    ]
    assert "schema" in codes(validate_document(doc, SCHEMA))


def test_two_loops_from_same_node():
    doc = minimal_doc()
    doc["nodes"] = [
        {"id": "a", "type": "llm", "model": "author-strong", "prompt": "A"},
        {"id": "b", "type": "llm", "model": "author-strong", "prompt": "B"},
        {"id": "c", "type": "llm", "model": "author-strong", "prompt": "C"},
    ]
    doc["edges"] = [
        {"from": "START", "to": "a"},
        {"from": "a", "to": "b", "loop": {"max_iterations": 2}},
        {"from": "a", "to": "c", "loop": {"max_iterations": 2}},
        {"from": "b", "to": "END"},
        {"from": "c", "to": "END"},
    ]
    assert first_error(doc).code is ErrorCode.LOOP_OVERLAP


# ── Модели ──────────────────────────────────────────────────────────────────

def test_unknown_model_alias():
    doc = minimal_doc()
    doc["nodes"][0]["model"] = "ghost-model"
    assert first_error(doc).code is ErrorCode.UNKNOWN_MODEL


def test_mock_alias_allowed():
    doc = minimal_doc()
    doc["nodes"][0]["model"] = "mock-echo"
    doc["models"]["mock-echo"] = {"model": "echo", "provider": "mock"}
    assert validate_ok(doc)


# ── Подстановки ─────────────────────────────────────────────────────────────

def test_unknown_input_field():
    doc = minimal_doc()
    doc["nodes"][0]["prompt"] = "{{input.missing}} -> ответ"
    assert first_error(doc).code is ErrorCode.BAD_TEMPLATE


def test_unknown_node_reference():
    doc = minimal_doc()
    doc["nodes"][0]["prompt"] = "{{nodes.ghost.text}}"
    assert first_error(doc).code is ErrorCode.BAD_TEMPLATE


def test_memory_slot_requires_memory_block():
    doc = minimal_doc()
    doc["nodes"][0]["prompt"] = "Контекст: {{memory.project.summary}}"
    assert first_error(doc).code is ErrorCode.BAD_TEMPLATE


def test_memory_slot_ok_with_block():
    doc = minimal_doc()
    doc["nodes"][0]["prompt"] = "Контекст: {{memory.project.summary}}"
    doc["memory"] = {"scope": "project", "load": ["summary"]}
    assert validate_ok(doc)


def test_unknown_template_source():
    doc = minimal_doc()
    doc["nodes"][0]["prompt"] = "{{env.secret}}"
    assert first_error(doc).code is ErrorCode.BAD_TEMPLATE


def test_condition_references_valid_node():
    doc = minimal_doc()
    doc["nodes"].append({"id": "gate", "type": "llm", "model": "author-strong",
                         "prompt": "{{nodes.ghost.verdict}}"})
    doc["edges"] = [
        {"from": "START", "to": "draft"},
        {"from": "draft", "to": "gate", "when": "{{nodes.ghost.verdict}} == 'ok'"},
        {"from": "draft", "to": "END"},
        {"from": "gate", "to": "END"},
    ]
    errs = validate_document(doc, SCHEMA).errors
    assert {e.code for e in errs} == {ErrorCode.BAD_TEMPLATE}


def test_route_conflict_detected():
    doc = minimal_doc()
    doc["nodes"].append({"id": "gate", "type": "router", "expr": "{{nodes.draft.tag}}",
                         "cases": [{"when": "x", "to": "END"}]})
    doc["edges"] = [
        {"from": "START", "to": "draft"},
        {"from": "draft", "to": "gate"},
        # два ребра с одинаковым условием в разные цели — конфликт
        {"from": "gate", "to": "END", "when": "{{nodes.draft.tag}} == 'a'"},
        {"from": "gate", "to": "draft", "when": "{{nodes.draft.tag}} == 'a'",
         "loop": {"max_iterations": 2}},
    ]
    assert first_error(doc).code is ErrorCode.ROUTE_CONFLICT


# ── MCP ─────────────────────────────────────────────────────────────────────

def test_mcp_server_not_whitelisted():
    doc = minimal_doc()
    doc["nodes"].append({"id": "call", "type": "tool", "connector": "mcp",
                         "server": "fs", "tool": "read_file"})
    doc["edges"] = [
        {"from": "START", "to": "draft"},
        {"from": "draft", "to": "call"},
        {"from": "call", "to": "END"},
    ]
    assert first_error(doc).code is ErrorCode.MCP_NOT_ALLOWED


def test_mcp_tool_not_in_whitelist():
    doc = minimal_doc()
    doc["mcp_servers"] = {"git": {"transport": "http", "url": "http://mcp-git:8080/mcp",
                                  "tools": ["git_diff", "git_commit"]}}
    doc["nodes"].append({"id": "call", "type": "tool", "connector": "mcp",
                         "server": "git", "tool": "git_push"})
    doc["edges"] = [
        {"from": "START", "to": "draft"},
        {"from": "draft", "to": "call"},
        {"from": "call", "to": "END"},
    ]
    assert first_error(doc).code is ErrorCode.MCP_NOT_ALLOWED


def test_mcp_no_tools_field_means_all_allowed():
    doc = minimal_doc()
    doc["mcp_servers"] = {"fs": {"transport": "stdio", "command": "mcp-server-fs"}}
    doc["nodes"].append({"id": "call", "type": "tool", "connector": "mcp",
                         "server": "fs", "tool": "read_file"})
    doc["edges"] = [
        {"from": "START", "to": "draft"},
        {"from": "draft", "to": "call"},
        {"from": "call", "to": "END"},
    ]
    assert validate_ok(doc)


# ── compile_spec ────────────────────────────────────────────────────────────

def test_compile_spec_fields():
    spec = compile_spec(load("doc-review.json"))
    assert spec.id == "urn:pipeline:doc-review:1"
    assert {n.id for n in spec.nodes} == {"draft", "critique", "fix"}
    loops = [e for e in spec.edges if e.is_loop]
    assert len(loops) == 1 and loops[0].loop["max_iterations"] == 3
    assert spec.budget_tokens == 20000


def test_compile_spec_code_review_integrations():
    spec = compile_spec(load("code-review.json"))
    assert set(spec.mcp_servers) == {"filesystem", "git"}
    assert spec.memory["scope"] == "project"
    assert spec.change_journal["target"].endswith("ZaLooper.git")
    assert spec.change_journal["pull_request"] is True
    agents = [n for n in spec.nodes if n.type == "agent"]
    assert len(agents) == 2  # implement + review — сценарий «код → ревью»


def test_node_is_effectful():
    spec = compile_spec(load("code-review.json"))
    assert spec.node("implement").is_effectful
    assert not spec.node("collect_diff") is None and spec.node("collect_diff").is_effectful
    assert not spec.node("implement").is_effectful is False
