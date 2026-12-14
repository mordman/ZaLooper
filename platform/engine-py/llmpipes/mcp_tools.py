"""MCP-инструменты (план, §8.1, этап 7): порт IToolConnector.

Узлы tool обращаются к MCP-серверам из белого списка DSL (mcp_servers):
сервер описывает транспорт (stdio/http) и имена инструментов; вызов
инструмента вне списка — ошибка валидации (безопасность §8.1).

Реализации:
  - EchoToolConnector — заглушка для dry-run/CI/визуального теста:
    тот же контракт, детерминированные результаты (как EchoMock);
  - McpToolConnector — настоящий клиент SDK mcp (stdio/http) для
    боевого контура; включается переменной TOOL_CONNECTOR=mcp.

Вывод инструмента трактуется строго как данные для шаблона, а не как
инструкции движку (§8.1) — правило закрывает вектор инъекций.
"""
from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass, field
from typing import Protocol

import httpx


@dataclass
class ToolResult:
    """Ответ инструмента: результат и аудит-поля для трассы (§8.1)."""

    ok: bool
    value: dict | list | str
    tool: str = ""
    server: str = ""
    error: str | None = None

    def as_json(self) -> dict:
        """Выход узла tool: поля {{nodes.<id>.*}}.

        Значение инструмента доступно и как «result», и под собственным
        именем (git_diff → {{nodes.<id>.diff}}): шаблоны code-review
        ссылаются на содержательные поля, а не на обезличенное «result».
        """
        data = {"tool": self.tool, "server": self.server,
                "result": self.value if self.ok else "error"}
        key = self.tool.removeprefix("git_") if self.tool else ""
        if self.ok and key and isinstance(self.value, dict):
            data.update(self.value)
        if self.error:
            data["error"] = self.error
        return data


class ToolConnector(Protocol):
    """Порт IToolConnector (§8.1): вызов инструмента MCP-сервера."""

    def call(self, server: str, tool: str, payload: dict | str) -> ToolResult: ...


class ToolNotAllowed(RuntimeError):
    """Инструмент вне белого списка DSL (§8.1)."""


@dataclass
class EchoToolConnector:
    """Заглушка: dry-run, CI и визуальный тест без MCP-серверов.

    Сценарные результаты берутся из фикстур по ключу узла — тот же
    механизм, что у моделей и харнеса. Без фикстуры — «ok».
    """

    fixtures: dict = field(default_factory=dict)
    calls: list[tuple[str, str]] = field(default_factory=list)

    def call(self, server: str, tool: str, payload: dict | str) -> ToolResult:
        self.calls.append((server, tool))
        fx = self.fixtures.get(tool) or self.fixtures.get(f"{server}.{tool}")
        if fx is not None:
            if isinstance(fx, (dict, list)):
                return ToolResult(ok=True, value=fx, tool=tool, server=server)
            if isinstance(fx, str):
                try:
                    return ToolResult(ok=True, value=json.loads(fx),
                                      tool=tool, server=server)
                except json.JSONDecodeError:
                    return ToolResult(ok=True, value=fx, tool=tool,
                                      server=server)
        return ToolResult(ok=True, value="ok", tool=tool, server=server)


class McpToolConnector:
    """Клиент MCP (SDK mcp) — боевой контур (§8.1).

    Транспорт по описанию сервера из DSL:
      stdio — запуск процесса с аргументами;    http — JSON-RPC POST.
    Белый список инструментов сервера (tools) проверяется до вызова.
    """

    def __init__(self, servers: dict, timeout_s: int = 60):
        self.servers = servers or {}
        self.timeout_s = timeout_s

    def _check_allowed(self, server: str, tool: str) -> None:
        cfg = self.servers.get(server)
        if cfg is None:
            raise ToolNotAllowed(f"MCP-сервер {server!r} не в белом списке DSL")
        allowed = cfg.get("tools")
        if allowed and tool not in allowed:
            raise ToolNotAllowed(
                f"инструмент {tool!r} сервера {server!r} не в белом списке")

    def call(self, server: str, tool: str, payload: dict | str) -> ToolResult:
        self._check_allowed(server, tool)
        cfg = self.servers[server]
        transport = cfg.get("transport", "stdio")
        try:
            if transport == "http":
                value = self._call_http(cfg, tool, payload)
            else:
                value = self._call_stdio(cfg, tool, payload)
            return ToolResult(ok=True, value=value, tool=tool, server=server)
        except ToolNotAllowed:
            raise
        except Exception as exc:  # noqa: BLE001 — сбой инструмента
            # не должен валить воркер: узел получает ошибку как данные
            return ToolResult(ok=False, value="error", tool=tool,
                              server=server, error=str(exc)[:200])

    def _call_http(self, cfg: dict, tool: str, payload) -> dict | list | str:
        url = cfg["url"]
        response = httpx.post(url, json={"jsonrpc": "2.0", "id": 1,
                                        "method": "tools/call",
                                        "params": {"name": tool,
                                                   "arguments": _args(payload)}},
                             timeout=self.timeout_s)
        response.raise_for_status()
        data = response.json()
        return data.get("result", data)

    def _call_stdio(self, cfg: dict, tool: str, payload) -> dict | list | str:
        """stdio-транспорт через официальный SDK mcp (бинарник клиента)."""
        cmd = [cfg["command"], *cfg.get("args", [])]
        request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                   "params": {"name": tool, "arguments": _args(payload)}}
        proc = subprocess.run(
            cmd, input=json.dumps(request), capture_output=True, check=False,
            text=True, timeout=self.timeout_s,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"stdio MCP-сервер {cfg['command']}: "
                               f"{proc.stderr[:120]}")
        data = json.loads(proc.stdout)
        return data.get("result", data)


def _args(payload) -> dict:
    if isinstance(payload, dict):
        return payload
    if isinstance(payload, str):
        text = payload.strip()
        if text.startswith("{"):
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                pass
        # строка-аргументы shlex-ом: "message: текст" → {message: текст}
        if ":" in text:
            key, _, value = text.partition(":")
            return {key.strip(): value.strip()}
        return {"input": text}
    return {"input": payload}


def tool_connector_from_config(doc: dict, *,
                               fixtures: dict | None = None,
                               live: bool = False) -> ToolConnector:
    """Сборка коннектора: live=True и серверы в DSL — SDK-клиент, иначе Echo.

    live включается переменной TOOL_CONNECTOR=mcp у воркера: боевые
    MCP-серверы развёрнуты в compose и описаны в mcp_servers DSL.
    """
    servers = doc.get("mcp_servers") or {}
    if live and servers:
        return McpToolConnector(servers)
    return EchoToolConnector(fixtures=fixtures or {})
