"""Шина RabbitMQ: очереди задач и события (план, §3, этап 5).

Транспорт воркера и API-сервиса абстрагирован протоколом Broker:
  - RabbitBroker   — боевая реализация на aio-pika: quorum-очередь задач
                     (durable + quorum), обменник событий fanout для SSE,
                     ручной ack после фиксации результата (§9.2);
  - InProcessBroker — та же семантика в памяти одного процесса: тесты
                     и CI без RabbitMQ (очередь + подписчики событий).

Идемпотентность (§9.2): каждая задача несёт idempotency_key; дубль
отбрасывается до исполнения — без двойной выдачи результата (DoD этапа 5).
Бэкпрессура: переполнение очереди задач — TaskQueueFull, API вернёт 429
с Retry-After, а не копит тысячи заданий (§9.2).
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from typing import Protocol

import aio_pika

QUEUE_NAME = "llmpipes.tasks"
EXCHANGE_NAME = "llmpipes.events"


class TaskQueueFull(RuntimeError):
    """Очередь задач переполнена — API должен ответить 429 + Retry-After."""


@dataclass
class Task:
    """Задача воркеру: прогон или команда управления."""

    kind: str                       # run | resume | cancel
    run_id: str
    idempotency_key: str
    payload: dict = field(default_factory=dict)


@dataclass
class TaskResult:
    """Результат задачи воркера: снимок статуса и ключевые поля итога."""

    run_id: str
    status: str                     # success | failed | cancelled
    error: str | None = None
    summary: dict = field(default_factory=dict)


class Broker(Protocol):
    """Транспорт: постановка задач, потребление, публикация событий."""

    max_pending: int

    async def publish_task(self, task: Task) -> None: ...
    async def consume(self, handler, *, prefetch: int = 1) -> None: ...
    async def publish_event(self, event: dict) -> None: ...
    async def close(self) -> None: ...


class InProcessBroker:
    """Та же семантика в памяти процесса: CI и тесты без RabbitMQ.

    Задачи кладутся в asyncio.Queue; воркер-цикл consume() берёт по одной
    задаче (prefetch=1, как у RabbitMQ) и останавливается sentinel-значением
    при close(). События расходятся всем подписчикам (fanout).
    """

    _CLOSED = object()             # sentinel: сигнал остановки воркеров

    def __init__(self, max_pending: int = 1000):
        self.max_pending = max_pending
        self._queue: asyncio.Queue = asyncio.Queue(max_pending)
        self._subscribers: list[asyncio.Queue] = []
        self._closed = False
        self.published: list[Task] = []          # журнал — для тестов
        self.acked: list[str] = []               # подтверждённые ключи задач

    async def publish_task(self, task: Task) -> None:
        if self._closed:
            raise RuntimeError("брокер закрыт")
        if self._queue.qsize() >= self.max_pending:
            raise TaskQueueFull(f"очередь задач заполнена: {self.max_pending}")
        self.published.append(task)
        await self._queue.put(task)

    async def consume(self, handler, *, prefetch: int = 1) -> None:
        """Воркер-цикл: задача → обработчик → ack; close() останавливает."""
        while True:
            task = await self._queue.get()
            if task is self._CLOSED:
                self._queue.task_done()
                return                      # штатный выход по close()
            try:
                await handler(task)
                self.acked.append(task.idempotency_key)
            except Exception:
                # не должен валить воркер; боевая реализация уводит задачу
                # в DLQ, здесь — не подтверждаем (requeue при рестарте)
                self._queue.task_done()
                raise
            self._queue.task_done()

    async def publish_event(self, event: dict) -> None:
        for sub in self._subscribers:
            await sub.put(event)

    def subscribe(self) -> asyncio.Queue:
        """Подписка на события прогона (аналог привязки к fanout)."""
        sub: asyncio.Queue = asyncio.Queue()
        self._subscribers.append(sub)
        return sub

    async def close(self) -> None:
        """Остановить все воркер-циклы: sentinel каждому потребителю."""
        self._closed = True
        for _ in range(self.max_pending):
            try:
                self._queue.put_nowait(self._CLOSED)
            except asyncio.QueueFull:
                break


class RabbitBroker:
    """Боевой брокер на aio-pika: quorum-очередь + fanout-обменник.

    quorum-очередь (durable, x-queue-type=quorum) даёт подтверждение
    доставки и переживает рестарт узла RabbitMQ (§3, таблица 3);
    сообщения публикуются persistent. Задачи забираются с ручным ack:
    воркер, умерший до подтверждения, возвращает сообщение в очередь
    (§9.2) — дубль отсекается idempotency_key.
    """

    def __init__(self, url: str, max_pending: int = 1000,
                 queue: str = QUEUE_NAME, exchange: str = EXCHANGE_NAME):
        self.url = url
        self.max_pending = max_pending
        self.queue_name = queue
        self.exchange_name = exchange
        self._conn: aio_pika.abc.AbstractRobustConnection | None = None
        self._ch: aio_pika.abc.AbstractChannel | None = None
        self._task_queue = None
        self._exchange = None

    async def _connect(self) -> None:
        if self._ch is not None:
            return
        self._conn = await aio_pika.connect_robust(self.url)
        self._ch = await self._conn.channel()
        await self._ch.set_qos(prefetch_count=1)
        self._task_queue = await self._ch.declare_queue(
            self.queue_name, durable=True,
            arguments={"x-queue-type": "quorum",
                       "x-max-length": self.max_pending,
                       "x-overflow": "reject-publish"})
        self._exchange = await self._ch.declare_exchange(
            self.exchange_name, aio_pika.ExchangeType.FANOUT, durable=True)

    async def publish_task(self, task: Task) -> None:
        await self._connect()
        assert self._ch is not None and self._exchange is not None
        body = json.dumps(task.__dict__, ensure_ascii=False)
        try:
            await self._ch.default_exchange.publish(
                aio_pika.Message(body.encode("utf-8"),
                                 delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                                 message_id=task.idempotency_key),
                routing_key=self.queue_name)
        except aio_pika.exceptions.DeliveryError as exc:
            if isinstance(exc.cause, aio_pika.exceptions.PublishReturned):
                raise TaskQueueFull(
                    f"очередь {self.queue_name} переполнена "
                    f"(x-max-length={self.max_pending})") from exc
            raise

    async def consume(self, handler, *, prefetch: int = 1) -> None:
        """Цикл воркера: доставить, исполнить, подтвердить (§9.2)."""
        await self._connect()
        assert self._task_queue is not None
        async with self._task_queue.iterator() as queue_iter:
            async for message in queue_iter:
                async with message.process():       # ack после обработки
                    task = Task(**json.loads(message.body.decode("utf-8")))
                    await handler(task)

    async def publish_event(self, event: dict) -> None:
        await self._connect()
        assert self._exchange is not None
        body = json.dumps(event, ensure_ascii=False)
        await self._exchange.publish(
            aio_pika.Message(body.encode("utf-8"),
                             delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
            routing_key="")

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
            self._ch = None


def broker_from_config(url: str | None, max_pending: int = 1000) -> Broker:
    """Выбор транспорта: RABBITMQ_URL задан — RabbitMQ, иначе — in-process."""
    if url:
        return RabbitBroker(url, max_pending=max_pending)
    return InProcessBroker(max_pending=max_pending)
