"""Dry-run из CLI: python3 -m llmpipes.dryrun <pipeline.json> <input.json> [--fixtures F]"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .runner import format_events, run_dry


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="llmpipes.dryrun",
        description="Исполнение конвейера на EchoMock без траты токенов (§8.3)")
    parser.add_argument("pipeline", help="файл конвейера (.json)")
    parser.add_argument("input", help="файл входа прогона (.json)")
    parser.add_argument("--fixtures", metavar="FILE",
                        help="JSON-файл сценарных ответов узлов {id: ответ}")
    args = parser.parse_args(argv)

    doc = json.loads(Path(args.pipeline).read_text(encoding="utf-8"))
    input_data = json.loads(Path(args.input).read_text(encoding="utf-8"))
    fixtures = None
    if args.fixtures:
        fixtures = json.loads(Path(args.fixtures).read_text(encoding="utf-8"))

    result = run_dry(doc, input_data, fixtures=fixtures)
    print(f"Статус: {result.status}" + (f" ({result.error})" if result.error else ""))
    print(f"Узлы: {result.nodes_executed}")
    print(f"Состояние: {json.dumps(result.state, ensure_ascii=False)}")
    print("Трасса:")
    print(format_events(result.events))
    return 0 if result.status == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
