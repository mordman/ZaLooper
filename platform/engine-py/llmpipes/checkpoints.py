"""Чекпоинты прогона: сохранение состояния и возобновление после сбоя.

План, §8.4 («Память и статус»): после каждого шага исполнитель сохраняет
снимок состояния; при сбое узла или исчерпании бюджета прогон возобновляется
с последнего целостного места — без повторного исполнения уже готовых узлов.

Контракт повторяет семантику чекпоинтов LangGraph (готовность к этапу 3
боевого движка), но хранение абстрагировано протоколом Checkpointer:
  - MemoryCheckpointer  — в памяти процесса (тесты, визуальный редактор);
  - JsonFileCheckpointer — файлы JSON (CLI, локальная отладка);
  - PostgreSQL-реализация — этап 5 (API и очереди).

Снимок совместим только с той же схемой конвейера: идентификатор и слепок
рёбер (fingerprint) сверяются при возобновлении — изменился граф, изменились
и правила маршрутизации, безопасного продолжения нет.
"""
from __future__ import annotations

import json
import os
import re
import tempfile
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Protocol

SAFE_ID = re.compile(r"[^A-Za-z0-9._-]")


@dataclass
class Checkpoint:
    """Снимок прогона между узлами: всё, что нужно продолжить исполнение."""

    VERSION = 2   # v1 — рёбра в очереди без оценки; v2 — только оценённые

    run_id: str
    pipeline_id: str
    edges_fingerprint: str          # слепок рёбер — защита от несовместимой схемы
    status: str                     # success | failed | running
    error: str | None
    input: dict                     # вход прогона (для разрешения шаблонов)
    memory: dict                    # снимок памяти ({{memory.*}})
    nodes: dict                     # выходы узлов: {{nodes.<id>.*}}
    state: dict                     # счётчики петель, tokens_spent
    nodes_executed: list[str]       # порядок исполнений — база счётчиков петель
    executed: list[str]             # узлы текущего прохода (дедупликация ромбов)
    queue: list[int]                # индексы рёбер spec.edges в порядке готовности
    events: list[dict]              # события трассы до снимка
    guard_fired: bool = False       # срабатывал ли loop_guard (точность трассы)
    version: int = VERSION

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> Checkpoint:
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


class Checkpointer(Protocol):
    """Хранилище чекпоинтов: один прогон — один снимок с перезаписью."""

    def save(self, checkpoint: Checkpoint) -> None: ...

    def load(self, run_id: str) -> Checkpoint | None: ...


@dataclass
class MemoryCheckpointer:
    """Чекпоинты в памяти процесса: тесты и визуальный редактор."""

    runs: dict[str, Checkpoint] = field(default_factory=dict)

    def save(self, checkpoint: Checkpoint) -> None:
        self.runs[checkpoint.run_id] = checkpoint

    def load(self, run_id: str) -> Checkpoint | None:
        return self.runs.get(run_id)


class JsonFileCheckpointer:
    """Чекпоинты в каталоге файлов JSON — CLI и локальная отладка.

    Файл <run_id>.json пишется атомарно (временный файл + os.replace),
    поэтому обрыв процесса не оставляет битый снимок.
    """

    def __init__(self, directory: str | Path):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)

    def _path(self, run_id: str) -> Path:
        return self.directory / (SAFE_ID.sub("_", run_id) + ".json")

    def save(self, checkpoint: Checkpoint) -> None:
        target = self._path(checkpoint.run_id)
        fd, tmp = tempfile.mkstemp(dir=self.directory, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(checkpoint.to_dict(), fh, ensure_ascii=False)
            os.replace(tmp, target)
        except BaseException:
            os.unlink(tmp)
            raise

    def load(self, run_id: str) -> Checkpoint | None:
        path = self._path(run_id)
        if not path.exists():
            return None
        return Checkpoint.from_dict(
            json.loads(path.read_text(encoding="utf-8")))

    def runs(self) -> list[str]:
        """Доступные идентификаторы прогонов (для выбора возобновления)."""
        return sorted(p.stem for p in self.directory.glob("*.json"))
