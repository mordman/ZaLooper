"""Домен: конвейер, узлы, рёбра и ошибки компиляции.

Слой Domain по Clean Architecture (план, §4): без привязки к фреймворкам.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class ErrorCode(str, Enum):
    """Коды ошибок валидации — стабильные, на них опираются тесты и редактор."""

    SCHEMA = "schema"                    # не прошла JSON-схема
    DUP_NODE = "dup_node"                 # повторяющийся id узла
    UNKNOWN_NODE = "unknown_node"         # ребро ссылается на несуществующий узел
    NO_START = "no_start"                 # нет рёбер из START
    NO_END = "no_end"                     # END недостижим
    UNREACHABLE = "unreachable"           # недостижимый узел
    LOOP_NO_LIMIT = "loop_no_limit"       # у петли нет max_iterations
    LOOP_OVERLAP = "loop_overlap"        # несколько активных петель на узле
    BAD_TEMPLATE = "bad_template"        # неразрешённая подстановка
    UNKNOWN_MODEL = "unknown_model"       # модель не из блока models
    MCP_NOT_ALLOWED = "mcp_not_allowed"   # инструмент вне белого списка
    ROUTE_CONFLICT = "route_conflict"     # пересекающиеся условия рёбер


@dataclass
class Node:
    """Узел конвейера. Полное описание полей — schemas/pipeline.schema.json."""
    id: str
    type: str
    model: str | None = None
    prompt: str | None = None
    connector: str | None = None
    server: str | None = None
    tool: str | None = None
    raw: dict = field(default_factory=dict)

    @property
    def is_effectful(self) -> bool:
        """Узлы с побочными эффектами: tool и agent (план, §9.2)."""
        return self.type in ("tool", "agent")


@dataclass
class Edge:
    """Ребро: безусловное, условное (when) или петля (loop)."""
    frm: str
    to: str
    when: str | None = None
    loop: dict | None = None

    @property
    def is_loop(self) -> bool:
        return self.loop is not None


@dataclass
class PipelineSpec:
    """Скомпилированный документ DSL: то, с чем работают движки."""
    id: str
    name: str
    nodes: list[Node]
    edges: list[Edge]
    models: dict[str, dict]
    mcp_servers: dict[str, dict]
    memory: dict | None
    change_journal: dict | None
    budget_tokens: int | None
    raw: dict = field(default_factory=dict)

    def node(self, node_id: str) -> Node | None:
        return next((n for n in self.nodes if n.id == node_id), None)

    def outgoing(self, node_id: str) -> list[Edge]:
        return [e for e in self.edges if e.frm == node_id]

    def incoming(self, node_id: str) -> list[Edge]:
        return [e for e in self.edges if e.to == node_id]


@dataclass
class ValidationError:
    """Ошибка валидации с кодом, путём к месту и человекочитаемым текстом."""
    code: ErrorCode
    path: str
    message: str

    def __str__(self) -> str:  # для CLI и тестов
        return f"[{self.code.value}] {self.path}: {self.message}"


@dataclass
class ValidationResult:
    errors: list[ValidationError] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    def add(self, code: ErrorCode, path: str, message: str) -> None:
        self.errors.append(ValidationError(code, path, message))

    def fail_fast(self) -> ValidationResult:
        """Оставить только первую ошибку — удобно для CLI."""
        self.errors = self.errors[:1]
        return self
