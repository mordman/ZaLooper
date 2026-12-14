"""Долгосрочная память прогонов (план, §8.4, этап 7): IMemoryStore.

Области памяти (scope) задают радиус видимости заметок:
  run | pipeline | project | user.

Заметки — короткие сводки, решения, замечания ревью и вердикты — пишутся
по политике из блока memory DSL и подставляются в промпты слотами
{{memory.<scope>.<name>}}. Так конвейер «ревью кода» помнит соглашения
проекта из предыдущих прогонов (DoD этапа 7: «конвейер читает память
предыдущих прогонов»).

Хранилище абстрагировано протоколом MemoryStore (порт IMemoryStore):
  - InProcessMemory  — словари в памяти процесса: тесты, dry-run,
                       визуальный редактор (EchoMock-контур);
  - JsonFileMemory   — файлы JSON в каталоге: локальная работа и CI
                       без PostgreSQL;
  - pgvector-реализация — этап CI/CD за пределами дорожной карты
                       (перпендикулярная нагрузка на БД не нужна для
                       контрактных тестов эквивалентности).
"""
from __future__ import annotations

import json
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from .templates import TEMPLATE_RE

VALID_SCOPES = {"run", "pipeline", "project", "user"}


class MemoryStore(Protocol):
    """Порт IMemoryStore (§8.4): чтение заметок по областям и запись."""

    def load(self, scope: str, names: list[str] | None = None) -> dict: ...

    def save(self, scope: str, notes: dict) -> None: ...


class InProcessMemory:
    """Память в памяти процесса: тесты и визуальный редактор."""

    def __init__(self, seed: dict | None = None):
        self.data: dict[str, dict] = {k: dict(v) for k, v in (seed or {}).items()}

    def load(self, scope: str, names: list[str] | None = None) -> dict:
        scope_data = self.data.get(scope, {})
        if names is None:
            return dict(scope_data)
        return {k: v for k, v in scope_data.items() if k in names}

    def save(self, scope: str, notes: dict) -> None:
        self.data.setdefault(scope, {}).update(notes)

    def as_dict(self) -> dict:
        """Снимок для чекпоинта прогона (§8.4): память переживает resume."""
        return {s: dict(notes) for s, notes in self.data.items()}


class JsonFileMemory:
    """Память в JSON-файлах каталога: локальная работа и CI.

    Один файл на область: <dir>/<scope>.json — атомарная запись через
    временный файл + os.replace, как у чекпоинтов.
    """

    def __init__(self, directory: str | Path):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)

    def _path(self, scope: str) -> Path:
        if scope not in VALID_SCOPES:
            raise ValueError(f"недопустимая область памяти: {scope!r}")
        return self.directory / f"{scope}.json"

    def load(self, scope: str, names: list[str] | None = None) -> dict:
        path = self._path(scope)
        if not path.exists():
            return {}
        data = json.loads(path.read_text(encoding="utf-8"))
        if names is None:
            return data
        return {k: v for k, v in data.items() if k in names}

    def save(self, scope: str, notes: dict) -> None:
        data = self.load(scope)
        data.update(notes)
        fd, tmp = tempfile.mkstemp(dir=self.directory, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, ensure_ascii=False)
            os.replace(tmp, self._path(scope))
        except BaseException:
            os.unlink(tmp)
            raise

    def prune(self, retain_days: int) -> None:
        """Политика retain_days (§8.4): заметки старше N дней удаляются.

        У файловой реализации поле _ts (дни-время записи) хранится рядом
        со значением; файлы без меток не удаляются (безопасный дефолт).
        """
        cutoff = time.time() - retain_days * 86400
        for scope in VALID_SCOPES:
            path = self._path(scope)
            if not path.exists():
                continue
            data = json.loads(path.read_text(encoding="utf-8"))
            fresh = {k: v for k, v in data.items()
                     if not (isinstance(v, dict) and v.get("_ts", 0) < cutoff)}
            if fresh != data:
                path.write_text(json.dumps(fresh, ensure_ascii=False),
                                encoding="utf-8")




# ── Политика памяти из DSL (§5, блок memory) ────────────────────────────────

@dataclass
class MemoryPolicy:
    """Разбор блока memory DSL: что грузить и когда сохранять.

    load  — имена заметок для подстановки {{memory.<scope>.<name>}};
    save  — политика записи: on=run_end, поля из итога прогона.
    """

    scope: str = "project"
    load: list[str] | None = None
    save_on: str | None = None
    save_fields: list[str] | None = None
    retain_days: int = 180

    @classmethod
    def from_doc(cls, doc: dict) -> MemoryPolicy:
        block = doc.get("memory") or {}
        scope = block.get("scope", "project")
        if scope not in VALID_SCOPES:
            raise ValueError(f"недопустимая область памяти в DSL: {scope!r}")
        save = block.get("save") or {}
        return cls(
            scope=scope,
            load=block.get("load"),
            save_on=save.get("on"),
            save_fields=save.get("fields"),
            retain_days=int(block.get("retain_days", 180)),
        )

    def memory_for_run(self, store: MemoryStore) -> dict:
        """Заметки для слотов {{memory.*}} одного прогона.

        Все имена из load получают заглушки "": слоты всегда разрешимы
        (UnknownSlotError не роняет узел), реальные заметки — поверх
        заглушек, если хранилище уже накопило их (DoD: конвейер читает
        память предыдущих прогонов).
        """
        notes = {name: "" for name in self.load or []}
        notes.update(store.load(self.scope, self.load))
        return {self.scope: notes}


def collect_memory_slots(doc: dict) -> dict[str, str]:
    """Все слоты {{memory.<scope>.<name>}} из промптов DSL — для заглушек.

    Возвращает дерево {scope: {name: ""}} — как GraphRunner._mock_memory,
    но с учётом областей: используется для пустых заглушек при визуальном
    тесте без БД и для валидации разрешимости слотов.
    """
    slots: dict = {}
    for node in doc.get("nodes", []):
        for text in (node.get("prompt"), node.get("task")):
            if not isinstance(text, str):
                continue
            for m in TEMPLATE_RE.finditer(text):
                if m.group(1) != "memory":
                    continue
                parts = m.group(2).split(".")
                if len(parts) < 2:
                    continue
                scope = parts[0]
                if scope not in VALID_SCOPES:
                    continue
                name = parts[-1]
                slots.setdefault(scope, {}).setdefault(name, "")
    return slots
