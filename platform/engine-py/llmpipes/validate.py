"""Валидатор DSL: JSON-схема + семантические проверки (план, §10.2).

Проверяет: структуру по схеме; достижимость END; отсутствие недостижимых
узлов; лимит итераций у каждой петли; условия условных рёбер одного источника
не пересекаются; все подстановки {{...}} разрешимы; модели узлов существуют;
инструменты MCP-узлов входят в белый список.

Использование:
    python3 -m llmpipes.validate path/to/pipeline.json [--pretty]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import jsonschema

from .domain import Edge, ErrorCode, Node, PipelineSpec, ValidationResult

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "schemas" / "pipeline.schema.json"

# подстановки: {{input.x}}, {{nodes.<id>.field}}, {{state.x}}, {{memory.<scope>.<name>}}
TEMPLATE_RE = re.compile(r"\{\{\s*([a-z_]+)\.([a-zA-Z0-9_.]+)\s*\}\}")
CONDITION_RE = re.compile(r"\{\{\s*nodes\.([a-z0-9_]+)\.([a-z0-9_]+)\s*\}\}\s*==\s*'([^']*)'")


def validate_document(doc: dict, schema: dict | None = None) -> ValidationResult:
    """Полная проверка документа DSL: схема + семантика. Ошибки — все сразу."""
    result = ValidationResult()
    schema = schema or json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    try:
        jsonschema.validate(doc, schema)
    except jsonschema.ValidationError as e:
        path = "/".join(str(p) for p in e.absolute_path) or "/"
        result.add(ErrorCode.SCHEMA, path, e.message)
        return result  # без валидной структуры семантика не проверяется
    _check_semantics(doc, result)
    return result


def compile_spec(doc: dict) -> PipelineSpec:
    """Разобрать валидный документ в PipelineSpec (для движков и тестов)."""
    return PipelineSpec(
        id=doc["id"],
        name=doc["name"],
        nodes=[Node(id=n["id"], type=n["type"], model=n.get("model"),
                    prompt=n.get("prompt"), connector=n.get("connector"),
                    server=n.get("server"), tool=n.get("tool"), raw=n)
               for n in doc["nodes"]],
        edges=[Edge(frm=e["from"], to=e["to"], when=e.get("when"), loop=e.get("loop"))
               for e in doc["edges"]],
        models=doc.get("models", {}),
        mcp_servers=doc.get("mcp_servers", {}),
        memory=doc.get("memory"),
        change_journal=doc.get("change_journal"),
        budget_tokens=doc.get("budget_tokens"),
        raw=doc,
    )


# ── Семантические проверки ──────────────────────────────────────────────────

def _check_semantics(doc: dict, result: ValidationResult) -> None:
    nodes = [n["id"] for n in doc["nodes"]]
    _check_unique(nodes, result)
    spec = compile_spec(doc)
    _check_graph(spec, result)
    _check_models(spec, result)
    _check_templates(spec, result)
    _check_mcp(spec, result)
    _check_routers(spec, result)


def _check_unique(node_ids: list[str], result: ValidationResult) -> None:
    seen: set[str] = set()
    for nid in node_ids:
        if nid in seen:
            result.add(ErrorCode.DUP_NODE, f"nodes/{nid}",
                       f"повторяющийся идентификатор узла: {nid}")
        seen.add(nid)


def _check_graph(spec: PipelineSpec, result: ValidationResult) -> None:
    node_ids = {n.id for n in spec.nodes}
    # каждое ребро ссылается на существующие узлы
    for e in spec.edges:
        if e.frm != "START" and e.frm not in node_ids:
            result.add(ErrorCode.UNKNOWN_NODE, f"edges/{e.frm}->{e.to}",
                       f"источник ребра не существует: {e.frm}")
        if e.to != "END" and e.to not in node_ids:
            result.add(ErrorCode.UNKNOWN_NODE, f"edges/{e.frm}->{e.to}",
                       f"цель ребра не существует: {e.to}")
    start_edges = [e for e in spec.edges if e.frm == "START"]
    if not start_edges:
        result.add(ErrorCode.NO_START, "edges", "нет рёбер из START")
        return
    # достижимость: BFS от START по рёбрам; обратные рёбра петель включаем
    reach = _reachable(spec)
    if "END" not in reach:
        result.add(ErrorCode.NO_END, "edges", "END недостижим из START")
    for n in spec.nodes:
        if n.id not in reach:
            result.add(ErrorCode.UNREACHABLE, f"nodes/{n.id}",
                       f"узел недостижим из START: {n.id}")
    # петли: обязателен max_iterations (схема гарантирует); счётчик не конфликтует
    for e in spec.edges:
        if e.is_loop and "max_iterations" not in (e.loop or {}):
            result.add(ErrorCode.LOOP_NO_LIMIT, f"edges/{e.frm}->{e.to}",
                       "у петли нет max_iterations")
    # несколько петель из одного узла раздувают счётчики — запрещаем
    loops_by_src: dict[str, list[Edge]] = {}
    for e in spec.edges:
        if e.is_loop:
            loops_by_src.setdefault(e.frm, []).append(e)
    for src, loops in loops_by_src.items():
        if len(loops) > 1:
            result.add(ErrorCode.LOOP_OVERLAP, f"nodes/{src}",
                       f"несколько активных петель из узла {src}: "
                       + ", ".join(f"{l.frm}->{l.to}" for l in loops))


def _reachable(spec: PipelineSpec) -> set[str]:
    """Все достижимые вершины, включая END (обратные рёбра петель проходим)."""
    reach: set[str] = set()
    queue = ["START"]
    while queue:
        cur = queue.pop()
        for e in spec.outgoing(cur):
            if e.to not in reach:
                reach.add(e.to)
                if e.to != "END":
                    queue.append(e.to)
    return reach


def _check_models(spec: PipelineSpec, result: ValidationResult) -> None:
    for n in spec.nodes:
        if n.type in ("llm", "agent") and n.model and n.model not in spec.models:
            result.add(ErrorCode.UNKNOWN_MODEL, f"nodes/{n.id}/model",
                       f"неизвестный псевдоним модели: {n.model}")


def _check_templates(spec: PipelineSpec, result: ValidationResult) -> None:
    """Все {{...}} в промптах, payload и условиях должны быть разрешимы."""
    node_ids = {n.id for n in spec.nodes}
    input_fields = _input_fields(spec.raw)
    for n in spec.nodes:
        for field_name, text in _templates_of(n):
            if not text:
                continue
            for m in TEMPLATE_RE.finditer(text):
                kind, rest = m.group(1), m.group(2)
                ok, detail = _resolve(kind, rest, node_ids, input_fields, spec)
                if not ok:
                    result.add(ErrorCode.BAD_TEMPLATE, f"nodes/{n.id}/{field_name}",
                               f"неразрешённая подстановка {{{{{kind}.{rest}}}}}: {detail}")


def _templates_of(n: Node) -> list[tuple[str, str]]:
    out = []
    if n.prompt:
        out.append(("prompt", n.prompt))
    raw = n.raw
    if "payload" in raw and isinstance(raw["payload"], str):
        out.append(("payload", raw["payload"]))
    if n.type == "agent" and isinstance(raw.get("task"), str):
        out.append(("task", raw["task"]))
    if n.type == "map" and isinstance(raw.get("items"), str):
        out.append(("items", raw["items"]))
    return out


def _resolve(kind: str, rest: str, node_ids: set, input_fields: set,
             spec: PipelineSpec) -> tuple[bool, str]:
    if kind == "input":
        return (rest.split(".")[0] in input_fields or rest in input_fields,
                "поля нет в input_schema")
    if kind == "nodes":
        ref = rest.split(".")[0]
        return (ref in node_ids, f"узла {ref} не существует")
    if kind == "state":
        return True, ""  # счётчики итераций создаются исполнятелем
    if kind == "memory":
        if spec.memory is None:
            return False, "блок memory не задан в DSL"
        scope = rest.split(".")[0]
        if scope not in ("run", "pipeline", "project", "user"):
            return False, f"неизвестная область памяти: {scope}"
        return True, ""
    return False, f"неизвестный источник подстановки: {kind}"


def _input_fields(doc: dict) -> set[str]:
    schema = doc.get("input_schema") or {}
    props = schema.get("properties") or {}
    return set(props.keys())


def _check_mcp(spec: PipelineSpec, result: ValidationResult) -> None:
    for n in spec.nodes:
        if n.type != "tool":
            continue
        if n.connector == "mcp":
            if not n.server or n.server not in spec.mcp_servers:
                result.add(ErrorCode.MCP_NOT_ALLOWED, f"nodes/{n.id}/server",
                           f"MCP-сервер не из белого списка: {n.server}")
                continue
            allowed = spec.mcp_servers[n.server].get("tools")
            # tools не задан → разрешены все инструменты сервера (раздел 5.5)
            if allowed and n.tool not in allowed:
                result.add(ErrorCode.MCP_NOT_ALLOWED, f"nodes/{n.id}/tool",
                           f"инструмент {n.tool} не входит в белый список сервера {n.server}")


def _check_routers(spec: PipelineSpec, result: ValidationResult) -> None:
    """Условия условных рёбер одного источника не должны пересекаться."""
    node_ids = {n.id for n in spec.nodes}
    for src in node_ids | {"START"}:
        conds = []
        for e in spec.outgoing(src):
            if e.when is None:
                continue
            m = CONDITION_RE.match(e.when.strip())
            if m:
                conds.append((m.group(1), m.group(2), m.group(3), e.to))
        seen: dict[tuple[str, str, str], str] = {}
        for node_ref, field, value, to in conds:
            key = (node_ref, field, value)
            if key in seen and seen[key] != to:
                result.add(ErrorCode.ROUTE_CONFLICT, f"edges/{src}",
                           f"пересекающиеся условия: {node_ref}.{field} == '{value}' "
                           f"ведёт и в {seen[key]}, и в {to}")
            seen[key] = to


# ── CLI ─────────────────────────────────────────────────────────────────────

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="llmpipes.validate",
                                     description="Валидация конвейера LLM Pipelines DSL v1.1")
    parser.add_argument("path", help="файл конвейера (.json)")
    parser.add_argument("--pretty", action="store_true",
                        help="только код ошибки и человекочитаемое сообщение")
    args = parser.parse_args(argv)
    path = Path(args.path)
    if not path.is_file():
        print(f"файл не найден: {path}")
        return 2
    doc = json.loads(path.read_text(encoding="utf-8"))
    result = validate_document(doc)
    if result.ok:
        print(f"OK: {doc.get('name', path.name)} — ошибок нет")
        return 0
    print(f"ОШИБКИ ({len(result.errors)}):")
    for err in result.errors:
        print(f"  {err.path}: {err.message}" if args.pretty else f"  {err}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
