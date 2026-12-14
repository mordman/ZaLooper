"""Точка входа воркера: python3 -m llmpipes.worker_main.

Отдельный процесс-воркер (deploy/docker-compose.yml, сервис worker):
пул без REST — задачи приходят из очереди RabbitMQ. Чекпоинты —
файлы в /data/checkpoints (том), чтобы переживать рестарт контейнера.

Если RABBITMQ_URL не задана, воркер работает с in-process брокером
и ждёт задач программно (для локальной диагностики); боевой контур —
RabbitMQ с quorum-очередью (§3, таблица 3).
"""
from __future__ import annotations

import asyncio
import os

from .broker import broker_from_config
from .checkpoints import JsonFileCheckpointer
from .worker import WorkerPool


async def main_async() -> None:
    broker = broker_from_config(os.environ.get("RABBITMQ_URL") or None,
                                max_pending=int(os.environ.get(
                                    "MAX_PENDING", "1000")))
    checkpointer = JsonFileCheckpointer(
        os.environ.get("CHECKPOINT_DIR", "/data/checkpoints"))
    pool = WorkerPool(broker=broker, checkpointer=checkpointer,
                      pipelines={},          # конвейеры публикуются через API
                      workers=int(os.environ.get("WORKERS", "8")),
                      engine=os.environ.get("ENGINE", "core"))
    await pool.start()
    print(f"воркер запущен: workers={pool.workers} engine={pool.engine} "
          f"broker={type(broker).__name__}")
    try:
        await asyncio.Event().wait()      # работает до остановки контейнера
    finally:
        await pool.stop()


def main() -> None:
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
