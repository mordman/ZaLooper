"""Разрешение шаблонов подстановок {{...}} (план, §5.3).

Контекст подстановок на этапе исполнения: input (вход прогона),
nodes (выходы шагов), state (счётчики и метаданные), memory (заметки).
Компилятор уже проверил разрешимость всех ссылок валидатором —
здесь только аккуратная подстановка без исключений по структуре.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

TEMPLATE_RE = re.compile(r"\{\{\s*([a-z_]+)\.([a-zA-Z0-9_.]+)\s*\}\}")


class UnknownSlotError(KeyError):
    """Слот существует в схеме, но значения нет в рантайме (баг движка)."""


@dataclass
class SlotContext:
    input: dict
    nodes: dict
    state: dict
    memory: dict

    def lookup(self, kind: str, rest: str):
        bucket = {"input": self.input, "nodes": self.nodes,
                  "state": self.state, "memory": self.memory}.get(kind)
        if bucket is None:
            raise UnknownSlotError(kind)
        cur = bucket
        for part in rest.split("."):
            if isinstance(cur, dict) and part in cur:
                cur = cur[part]
            else:
                raise UnknownSlotError(f"{kind}.{rest}")
        return cur


def resolve(text: str, ctx: SlotContext) -> str:
    """Подставить все {{...}} в тексте. Неразрешённый слот — UnknownSlotError."""
    def _sub(m: re.Match) -> str:
        value = ctx.lookup(m.group(1), m.group(2))
        return value if isinstance(value, str) else _to_str(value)

    return TEMPLATE_RE.sub(_sub, text)


def _to_str(value) -> str:
    import json
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)
