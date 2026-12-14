"""Агентский харнес (план, §8.2, этап 7): порт IHarnessGateway.

Узлы agent — это не один вызов модели, а агентский цикл: планирование,
правки файлов с проверкой компиляции, запуск тестов, чтение диагностики.
Его исполняет харнес: OpenCode (движок за HTTP-сервером, сессии в SQLite)
развёрнут сайдкаром рядом с воркерами. Платформа ставит задачу по HTTP,
передавая задание, белый список инструментов и лимиты.

Реализации:
  - EchoHarness  — заглушка для dry-run/CI/визуального теста: тот же
                   контракт, детерминированные ответы (как EchoMock);
  - OpenCodeHarness — адаптер к HTTP-серверу OpenCode (HARNESS_URL);
                   включается переменной окружения HARNESS_OPENCODE_URL.

Контракт одинаков, поэтому конвейер с узлами agent одинаково исполняется
в мок-контуре (без OpenCode) и в боевом (с сайдкаром) — взаимозаменяемость
по Лискову (§4.1).
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Protocol

import httpx


@dataclass
class HarnessResult:
    """Ответ харнеса узлу agent: отчёт, файлы, вердикт сессии.

    extra — дополнительные поля ответа харнеса (summary, decisions и др.):
    попадают в выход узла как есть, чтобы политики memory.save (§8.4)
    и слоты {{nodes.<id>.<extra>}} работали без изменений ядра.
    """

    report: str
    changed_files: list[str] = field(default_factory=list)
    verdict: str = "approve"          # approve | request_changes
    session_id: str = ""
    usage: dict = field(default_factory=dict)
    extra: dict = field(default_factory=dict)

    def as_json(self) -> dict:
        """Выход узла agent: поля для слотов {{nodes.<id>.*}}."""
        out = {"report": self.report,
               "changed_files": self.changed_files,
               "verdict": self.verdict,
               "session_id": self.session_id}
        out.update(self.extra)
        return out


class HarnessGateway(Protocol):
    """Порт IHarnessGateway (§8.2): задача в, результат — наружу."""

    def execute(self, node_id: str, task: str, *,
                session: str = "new",
                tools: list[str] | None = None,
                model: str | None = None,
                timeout_s: int = 600) -> HarnessResult: ...


@dataclass
class EchoHarness:
    """Заглушка харнеса: dry-run, CI и визуальный тест без OpenCode.

    Сценарные ответы берутся из фикстур EchoMock по ключу узла —
    тот же механизм, что у моделей: fixtures = {"implement": {...}}.
    Без фикстуры — детерминированный эхо-отчёт.
    """

    fixtures: dict = field(default_factory=dict)
    calls: list[str] = field(default_factory=list)

    def execute(self, node_id: str, task: str, *,
                session: str = "new",
                tools: list[str] | None = None,
                model: str | None = None,
                timeout_s: int = 600) -> HarnessResult:
        self.calls.append(node_id)
        fx = self.fixtures.get(node_id)
        if isinstance(fx, (dict, list)):
            data = fx if isinstance(fx, dict) else {"report": json.dumps(fx)}
            return self._from_data(node_id, data)
        if isinstance(fx, str):
            try:
                return self._from_data(node_id, json.loads(fx), fallback=fx)
            except json.JSONDecodeError:
                return HarnessResult(report=fx, session_id=f"echo-{node_id}",
                                     usage={"total_tokens": 0})
        return HarnessResult(
            report=f"EchoHarness: задача принята — {task[:80]}…",
            changed_files=[], verdict="approve",
            session_id=f"echo-{node_id}", usage={"total_tokens": 0})

    @staticmethod
    def _from_data(node_id: str, data: dict,
                   fallback: str | None = None) -> HarnessResult:
        """Фикстура → HarnessResult: известные поля + extra (summary и др.)."""
        known = {"report", "changed_files", "verdict", "session_id", "usage"}
        extra = {k: v for k, v in data.items() if k not in known}
        return HarnessResult(
            report=str(data.get("report", fallback or
                                "EchoHarness: отчёт готов")),
            changed_files=list(data.get("changed_files", [])),
            verdict=str(data.get("verdict", "approve")),
            session_id=str(data.get("session_id", f"echo-{node_id}")),
            usage=dict(data.get("usage", {"total_tokens": 0})),
            extra=extra,
        )


class OpenCodeHarness:
    """Адаптер сайдкара OpenCode: POST /session, тот же контракт.

    OpenCode работает как движок за HTTP-сервером (§8.2): платформа
    ставит задачу, передавая задание, инструменты и лимиты; сессии
    хранятся в SQLite харнеса и продолжаются между прогонами.
    Формат запроса/ответа зафиксирован контрактными тестами.
    """

    def __init__(self, base_url: str, timeout_s: int = 600):
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s

    def execute(self, node_id: str, task: str, *,
                session: str = "new",
                tools: list[str] | None = None,
                model: str | None = None,
                timeout_s: int = 600) -> HarnessResult:
        response = httpx.post(
            f"{self.base_url}/session",
            json={"task": task, "session": session,
                  "tools": tools or [], "model": model,
                  "timeout_s": min(timeout_s, self.timeout_s),
                  "metadata": {"node_id": node_id}},
            timeout=self.timeout_s)
        response.raise_for_status()
        data = response.json()
        return HarnessResult(
            report=data.get("report", ""),
            changed_files=list(data.get("changed_files", [])),
            verdict=data.get("verdict", "approve"),
            session_id=data.get("session_id", ""),
            usage=data.get("usage", {}),
        )


def harness_from_config(url: str | None = None,
                        fixtures: dict | None = None) -> HarnessGateway:
    """Выбор харнеса: HARNESS_OPENCODE_URL задан — OpenCode, иначе Echo."""
    if url:
        return OpenCodeHarness(url)
    return EchoHarness(fixtures=fixtures or {})
