"""Dry-run из CLI: python3 -m llmpipes.dryrun <pipeline.json> [input.json]

Параметры чекпоинтов (§8.4):
  --checkpoints DIR   сохранять снимки прогона в каталог;
  --resume RUN_ID     возобновить сбойный прогон (input.json не нужен);
  --run-id ID         задать идентификатор нового прогона;
  --fail-on NODE      эмулировать сбой узла (проверка возобновления).

Пример сеанса сбоев и восстановления:
  python3 -m llmpipes.dryrun p.json in.json --checkpoints /tmp/cp --fail-on fix
  python3 -m llmpipes.dryrun p.json --checkpoints /tmp/cp --resume <RUN_ID>
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .checkpoints import JsonFileCheckpointer
from .runner import format_events, run_dry


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="llmpipes.dryrun",
        description="Исполнение конвейера на EchoMock без траты токенов (§8.3)")
    parser.add_argument("pipeline", help="файл конвейера (.json)")
    parser.add_argument("input", nargs="?",
                        help="файл входа прогона (.json); не нужен при --resume")
    parser.add_argument("--fixtures", metavar="FILE",
                        help="JSON-файл сценарных ответов узлов {id: ответ}")
    parser.add_argument("--checkpoints", metavar="DIR",
                        help="каталог чекпоинтов: сохранение и возобновление (§8.4)")
    parser.add_argument("--resume", metavar="RUN_ID",
                        help="возобновить сбойный прогон из чекпоинта")
    parser.add_argument("--run-id", metavar="ID",
                        help="идентификатор нового прогона (по умолчанию случайный)")
    parser.add_argument("--fail-on", metavar="NODE[,NODE]",
                        help="эмулировать сбой узла (узлов) — проверка resume")
    args = parser.parse_args(argv)

    if args.resume and not args.checkpoints:
        parser.error("--resume требует --checkpoints DIR")
    if not args.resume and not args.input:
        parser.error("нужен файл входа (или --resume RUN_ID --checkpoints DIR)")

    doc = json.loads(Path(args.pipeline).read_text(encoding="utf-8"))
    input_data = None
    if args.input:
        input_data = json.loads(Path(args.input).read_text(encoding="utf-8"))
    fixtures = None
    if args.fixtures:
        fixtures = json.loads(Path(args.fixtures).read_text(encoding="utf-8"))
    fail_on = None
    if args.fail_on:
        fail_on = {n.strip() for n in args.fail_on.split(",") if n.strip()}

    checkpointer = JsonFileCheckpointer(args.checkpoints) if args.checkpoints else None

    result = run_dry(doc, input_data, fixtures=fixtures, checkpointer=checkpointer,
                     run_id=args.run_id, resume_run_id=args.resume, fail_on=fail_on)

    if checkpointer is not None:
        print(f"Прогон: {result.run_id}" + (" (возобновлён)" if result.resumed else ""))
    print(f"Статус: {result.status}" + (f" ({result.error})" if result.error else ""))
    print(f"Узлы: {result.nodes_executed}")
    print(f"Состояние: {json.dumps(result.state, ensure_ascii=False)}")
    print("Трасса:")
    print(format_events(result.events))
    if checkpointer is not None and result.status != "success":
        print(f"Возобновление: python3 -m llmpipes.dryrun {args.pipeline} "
              f"--checkpoints {args.checkpoints} --resume {result.run_id}")
    return 0 if result.status == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
