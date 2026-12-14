"""CLI платформы (план, §3 «CLI-клиент», этап 6): CI и локальная работа.

Работает в двух режимах:
  --api URL   через REST-сервис этапа 5 (публикация, прогон, статусы,
              resume, SSE-события в консоль);
  без --api   in-process: валидация и прогон на EchoMock без токенов —
              dry-run из CI и скриптов.

Примеры:
  python -m llmpipes.cli validate examples/doc-review.json
  python -m llmpipes.cli run examples/doc-review.json \
      examples/doc-review.input.json --fixtures fx.json
  python -m llmpipes.cli publish examples/doc-review.json --api http://api:8000
  python -m llmpipes.cli run-api urn:pipeline:doc-review:1 input.json \
      --api http://api:8000 --wait
  python -m llmpipes.cli status <run_id> --api http://api:8000
  python -m llmpipes.cli resume <run_id> --api http://api:8000 --wait
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from .runner import format_events
from .validate import validate_document


def _read_json(path: str) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


# ── Команды in-process (без API) ────────────────────────────────────────────

def cmd_validate(args: argparse.Namespace) -> int:
    doc = _read_json(args.pipeline)
    result = validate_document(doc)
    if result.ok:
        print(f"OK: {doc.get('id')} — валиден "
              f"({len(doc.get('nodes', []))} узлов, "
              f"{len(doc.get('edges', []))} рёбер)")
        return 0
    for e in result.errors:
        print(f"ошибка [{e.code.value}] {e.path}: {e.message}")
    return 1


def cmd_run(args: argparse.Namespace) -> int:
    """Прогон на EchoMock без токенов: dry-run из CLI (§8.3).

    --resume RUN_ID возобновляет сбойный прогон из чекпоинта (§8.4):
    вход не нужен, сценарные фикстуры переопределяют ответы узлов.
    """
    from .checkpoints import JsonFileCheckpointer
    from .runner import run_dry
    fixtures = _read_json(args.fixtures) if args.fixtures else {}
    checkpointer = JsonFileCheckpointer(args.checkpoints) if args.checkpoints else None
    fail_on = set(args.fail_on or [])
    resume_id = args.resume[0] if isinstance(args.resume, list) else args.resume
    result = run_dry(_read_json(args.pipeline),
                     None if resume_id else _read_json(args.input),
                     fixtures=fixtures, checkpointer=checkpointer,
                     run_id=args.run_id, fail_on=fail_on,
                     resume_run_id=resume_id)
    print(f"Статус: {result.status}" + (f" ({result.error})" if result.error else ""))
    print(f"Узлы: {result.nodes_executed}")
    print(f"Состояние: {json.dumps(result.state, ensure_ascii=False)}")
    if args.trace:
        print("Трасса:")
        print(format_events(result.events))
    return 0 if result.status == "success" else 1


# ── Клиент REST API (этап 5) ───────────────────────────────────────────────

class ApiClient:
    """Тонкий клиент REST: publish → run → status/resume/cancel."""

    def __init__(self, base_url: str):
        import httpx
        self.http = httpx.Client(base_url=base_url, timeout=30.0)

    def publish(self, doc: dict) -> dict:
        r = self.http.post("/v1/pipelines", json={"document": doc})
        r.raise_for_status()
        return r.json()

    def run(self, pipeline_id: str, input_data: dict,
            fixtures: dict | None = None) -> dict:
        r = self.http.post("/v1/runs", json={
            "pipeline_id": pipeline_id, "input": input_data,
            "fixtures": fixtures or {}})
        if r.status_code == 429:
            retry = r.headers.get("retry-after", "2")
            raise SystemExit(f"429: очередь переполнена, повторите через {retry}s")
        r.raise_for_status()
        return r.json()

    def status(self, run_id: str) -> dict:
        r = self.http.get(f"/v1/runs/{run_id}")
        r.raise_for_status()
        return r.json()

    def resume(self, run_id: str, fixtures: dict | None = None) -> dict:
        r = self.http.post(f"/v1/runs/{run_id}/resume",
                           json={"fixtures": fixtures} if fixtures else None)
        r.raise_for_status()
        return r.json()

    def cancel(self, run_id: str) -> dict:
        r = self.http.post(f"/v1/runs/{run_id}/cancel")
        r.raise_for_status()
        return r.json()

    def wait(self, run_id: str, timeout: float = 60.0,
             poll: float = 0.2) -> dict:
        """Опрос статуса до терминального (§3: CLI из CI)."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            info = self.status(run_id)
            if info.get("status") in {"success", "failed", "cancelled"}:
                return info
            time.sleep(poll)
        raise SystemExit(f"таймаут ожидания прогона {run_id}")


def cmd_publish(args: argparse.Namespace) -> int:
    client = ApiClient(args.api)
    info = client.publish(_read_json(args.pipeline))
    print(f"опубликован: {info['pipeline_id']} "
          f"({info['nodes']} узлов, {info['edges']} рёбер)")
    return 0


def cmd_run_api(args: argparse.Namespace) -> int:
    client = ApiClient(args.api)
    fixtures = _read_json(args.fixtures) if args.fixtures else None
    run = client.run(args.pipeline_id, _read_json(args.input), fixtures)
    run_id = run["run_id"]
    print(f"прогон поставлен: {run_id}")
    if not args.wait:
        return 0
    info = client.wait(run_id, timeout=args.timeout)
    print(f"Статус: {info['status']}" +
          (f" ({info.get('error')})" if info.get("error") else ""))
    if "summary" in info:
        print(f"Узлы: {info['summary'].get('nodes_executed')}")
        print(f"Состояние: {json.dumps(info['summary'].get('state', {}),
                                     ensure_ascii=False)}")
    return 0 if info["status"] == "success" else 1


def cmd_status(args: argparse.Namespace) -> int:
    client = ApiClient(args.api)
    print(json.dumps(client.status(args.run_id), ensure_ascii=False, indent=2))
    return 0


def cmd_resume(args: argparse.Namespace) -> int:
    client = ApiClient(args.api)
    fixtures = _read_json(args.fixtures) if args.fixtures else None
    print(json.dumps(client.resume(args.run_id, fixtures),
                     ensure_ascii=False))
    if args.wait:
        info = client.wait(args.run_id, timeout=args.timeout)
        print(f"Статус: {info['status']}" +
              (f" ({info.get('error')})" if info.get("error") else ""))
        return 0 if info["status"] == "success" else 1
    return 0


def cmd_cancel(args: argparse.Namespace) -> int:
    client = ApiClient(args.api)
    print(json.dumps(client.cancel(args.run_id), ensure_ascii=False))
    return 0


# ── Разбор аргументов ──────────────────────────────────────────────────────

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="llmpipes.cli",
        description="CLI платформы LLM-конвейеров: валидация, dry-run, "
                    "публикация и прогоны через REST API (этап 6)")
    sub = parser.add_subparsers(dest="command", required=True)

    v = sub.add_parser("validate", help="валидация документа DSL")
    v.add_argument("pipeline")
    v.set_defaults(func=cmd_validate)

    r = sub.add_parser("run", help="прогон на EchoMock без токенов (dry-run)")
    r.add_argument("pipeline")
    r.add_argument("input", nargs="?",
                   help="вход прогона (не нужен с --resume)")
    r.add_argument("--fixtures")
    r.add_argument("--checkpoints", help="каталог чекпоинтов (§8.4)")
    r.add_argument("--run-id")
    r.add_argument("--resume", metavar="RUN_ID",
                   help="возобновить прогон из чекпоинта")
    r.add_argument("--fail-on", action="append",
                   help="узел с эмулированным сбоем (можно несколько)")
    r.add_argument("--trace", action="store_true", help="печать трассы")
    r.set_defaults(func=cmd_run)

    p = sub.add_parser("publish", help="опубликовать конвейер через API")
    p.add_argument("pipeline")
    p.add_argument("--api", required=True, help="базовый URL, http://host:8000")
    p.set_defaults(func=cmd_publish)

    ra = sub.add_parser("run-api", help="прогон через API (--wait — ждать итога)")
    ra.add_argument("pipeline_id")
    ra.add_argument("input")
    ra.add_argument("--api", required=True)
    ra.add_argument("--fixtures")
    ra.add_argument("--wait", action="store_true")
    ra.add_argument("--timeout", type=float, default=60.0)
    ra.set_defaults(func=cmd_run_api)

    s = sub.add_parser("status", help="статус прогона")
    s.add_argument("run_id")
    s.add_argument("--api", required=True)
    s.set_defaults(func=cmd_status)

    res = sub.add_parser("resume", help="возобновить прогон по чекпоинту")
    res.add_argument("run_id")
    res.add_argument("--api", required=True)
    res.add_argument("--fixtures")
    res.add_argument("--wait", action="store_true")
    res.add_argument("--timeout", type=float, default=60.0)
    res.set_defaults(func=cmd_resume)

    c = sub.add_parser("cancel", help="кооперативная отмена прогона")
    c.add_argument("run_id")
    c.add_argument("--api", required=True)
    c.set_defaults(func=cmd_cancel)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except FileNotFoundError as e:
        print(f"файл не найден: {e}", file=sys.stderr)
        return 2
    except json.JSONDecodeError as e:
        print(f"битый JSON: {e}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
