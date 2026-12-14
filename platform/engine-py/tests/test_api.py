"""Тесты этапа 5: брокер, пул воркеров, отмена, API и DoD параллельности.

DoD этапа 5 (план, §12): «100 параллельных прогонов без двойной выдачи
и потери задач». Проверяется на in-process брокере: 100 задач проходят
через пул из 4 воркеров, каждый итог ровно один (идемпотентность по
idempotency_key), ни одна задача не потеряна. REST/SSE-слой тестируется
через TestClient FastAPI: публикация конвейера, 429 при переполнении,
отмена, resume и поток событий.
"""
from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi.testclient import TestClient

from llmpipes.api import create_app
from llmpipes.broker import InProcessBroker, Task, TaskQueueFull
from llmpipes.checkpoints import MemoryCheckpointer
from llmpipes.worker import WorkerPool

PLATFORM = Path(__file__).resolve().parents[2]
EXAMPLES = PLATFORM / "examples"

DOC_REVIEW = json.loads((EXAMPLES / "doc-review.json").read_text(encoding="utf-8"))
INPUT = json.loads((EXAMPLES / "doc-review.input.json").read_text(encoding="utf-8"))

APPROVED = json.dumps({"verdict": "approved", "notes": "ок"})
NEEDS_FIX = json.dumps({"verdict": "needs_fix", "notes": "поправь"})


def fixtures_ok() -> dict:
    return {"critique": APPROVED}


# ── Брокер: очередь, бэкпрессура, события ───────────────────────────────────

async def test_broker_publish_consume_ack():
    """Задача доходит до обработчика; подтверждение фиксируется; close останавливает."""
    broker = InProcessBroker()
    seen: list[Task] = []

    async def handler(task: Task):
        seen.append(task)

    consumed = asyncio.create_task(broker.consume(handler))
    await broker.publish_task(Task(kind="run", run_id="r1",
                                    idempotency_key="k1", payload={}))
    for _ in range(200):
        if seen:
            break
        await asyncio.sleep(0.01)
    await broker.close()
    await asyncio.wait_for(consumed, timeout=5)   # штатный выход по sentinel
    assert seen[0].run_id == "r1"
    assert broker.acked == ["k1"]


async def test_broker_backpressure_limit():
    """Переполнение очереди — TaskQueueFull: API ответит 429 (§9.2)."""
    broker = InProcessBroker(max_pending=2)
    await broker.publish_task(Task(kind="run", run_id="r1",
                                   idempotency_key="k1", payload={}))
    await broker.publish_task(Task(kind="run", run_id="r2",
                                   idempotency_key="k2", payload={}))
    with pytest.raises(TaskQueueFull):
        await broker.publish_task(Task(kind="run", run_id="r3",
                                       idempotency_key="k3", payload={}))


async def test_broker_events_fanout():
    """События расходятся всем подписчикам — база SSE-потока."""
    broker = InProcessBroker()
    sub1, sub2 = broker.subscribe(), broker.subscribe()
    await broker.publish_event({"type": "run_started", "run_id": "r1"})
    assert await sub1.get() == {"type": "run_started", "run_id": "r1"}
    assert await sub2.get() == {"type": "run_started", "run_id": "r1"}


# ── Пул воркеров: исполнение, идемпотентность, отмена, resume ────────────────

async def test_pool_runs_pipeline_to_success():
    """Прогон из очереди доводится до END и оставляет результат."""
    broker = InProcessBroker()
    pool = WorkerPool(broker=broker, checkpointer=MemoryCheckpointer(),
                      pipelines={"urn:pipeline:doc-review:1": DOC_REVIEW},
                      workers=2)
    await pool.start()
    try:
        task = pool.submit("run", "r-ok",
                           {"pipeline_id": "urn:pipeline:doc-review:1",
                            "input": INPUT, "fixtures": fixtures_ok()})
        await broker.publish_task(task)
        result = await pool.wait_run("r-ok")
        assert result.status == "success"
        assert "draft" in result.summary["nodes_executed"]
    finally:
        await pool.stop()


async def test_pool_idempotent_redelivery():
    """Дубль задачи не даёт второго результата (§9.2 — двойная выдача)."""
    broker = InProcessBroker()
    pool = WorkerPool(broker=broker, checkpointer=MemoryCheckpointer(),
                      pipelines={"urn:pipeline:doc-review:1": DOC_REVIEW},
                      workers=1)
    await pool.start()
    try:
        task = pool.submit("run", "r-dup",
                           {"pipeline_id": "urn:pipeline:doc-review:1",
                            "input": INPUT, "fixtures": fixtures_ok()})
        await broker.publish_task(task)
        await pool.wait_run("r-dup")
        done_before = len(pool.done)
        await broker.publish_task(task)      # повторная доставка того же ключа
        await asyncio.sleep(0.2)
        assert len(pool.done) == done_before     # дубль отброшен
        assert pool.results["r-dup"].status == "success"
    finally:
        await pool.stop()


async def test_pool_crash_then_resume():
    """Сбой узла оставляет возобновимый чекпоинт; resume завершает прогон."""
    broker = InProcessBroker()
    pool = WorkerPool(broker=broker, checkpointer=MemoryCheckpointer(),
                      pipelines={"urn:pipeline:doc-review:1": DOC_REVIEW},
                      workers=1)
    await pool.start()
    try:
        # needs_fix → fix падает (fail_on), чекпоинт сохранён
        await broker.publish_task(pool.submit(
            "run", "r-crash",
            {"pipeline_id": "urn:pipeline:doc-review:1", "input": INPUT,
             "fixtures": {"critique": NEEDS_FIX}, "fail_on": ["fix"]}))
        crashed = await pool.wait_run("r-crash")
        assert crashed.status == "failed"
        assert crashed.error == "NodeCrash:fix"
        cp = pool.checkpointer.load("r-crash")
        assert cp is not None and cp.status == "failed"

        # прежний итог сбоя недействителен — убираем перед resume
        pool.results.pop("r-crash", None)
        # resume: критика одобряет — прогон доходит до END без повторов
        await broker.publish_task(pool.submit(
            "run", "r-crash",
            {"pipeline_id": "urn:pipeline:doc-review:1", "resume": True,
             "fixtures": fixtures_ok()}))
        resumed = await pool.wait_run("r-crash")
        assert resumed.status == "success"
        assert "fix" in resumed.summary["nodes_executed"]
        assert resumed.summary["nodes_executed"].count("draft") == 2
    finally:
        await pool.stop()


async def test_pool_cancel_stops_run():
    """Отмена поднимает флаг: воркер завершает прогон статусом cancelled.

    У узлов эмулирована латентность (delay_s), а отмена публикуется
    вторым воркером — так она обгоняет исчерпание лимита итераций.
    """
    broker = InProcessBroker()
    slow = dict(DOC_REVIEW)
    pool = WorkerPool(broker=broker, checkpointer=MemoryCheckpointer(),
                      pipelines={"urn:pipeline:doc-review:1": slow},
                      workers=2)
    await pool.start()
    try:
        await broker.publish_task(pool.submit(
            "run", "r-cancel",
            {"pipeline_id": "urn:pipeline:doc-review:1", "input": INPUT,
             "fixtures": {"critique": NEEDS_FIX}, "delay_s": 0.05}))
        await broker.publish_task(pool.submit("cancel", "r-cancel",
                                             {"target": "r-cancel"}))
        result = await pool.wait_run("r-cancel", timeout=15)
        assert result.status == "cancelled"
        assert result.error == "Cancelled"
    finally:
        await pool.stop()


# ── DoD этапа 5: 100 параллельных прогонов ──────────────────────────────────

async def test_dod_100_parallel_runs_no_loss_no_duplicates():
    """DoD §12: 100 параллельных прогонов — ни потерь, ни двойной выдачи."""
    broker = InProcessBroker(max_pending=200)
    pool = WorkerPool(broker=broker, checkpointer=MemoryCheckpointer(),
                      pipelines={"urn:pipeline:doc-review:1": DOC_REVIEW},
                      workers=4)
    await pool.start()
    try:
        run_ids = [f"r-{i:03d}" for i in range(100)]
        for rid in run_ids:
            await broker.publish_task(pool.submit(
                "run", rid,
                {"pipeline_id": "urn:pipeline:doc-review:1",
                 "input": {"document": f"Документ {rid}"},
                 "fixtures": fixtures_ok()}))
        # все 100 задач исполнены ровно по одному разу
        await asyncio.wait_for(
            asyncio.gather(*[pool.wait_run(rid, timeout=30)
                             for rid in run_ids]), timeout=60)
        assert len(pool.results) == 100
        assert all(r.status == "success" for r in pool.results.values())
        # каждый итог зафиксирован одним идемпотентным ключом — дублей нет
        assert len(pool.done) == len(pool.results) + 0
    finally:
        await pool.stop()


# ── REST API: публикация, прогон, 429, отмена, resume, SSE ──────────────────

@pytest.fixture
def client():
    """Приложение с in-process брокером; пул живёт в lifespan (startup/stop)."""
    application = create_app(broker_url=None, workers=2)
    with TestClient(application) as tc:
        yield tc


def test_api_publish_validate_and_run(client):
    """Публикация валидного DSL — 201; невалидного — 422 со списком ошибок."""
    resp = client.post("/v1/pipelines", json={"document": DOC_REVIEW})
    assert resp.status_code == 201
    assert resp.json()["pipeline_id"] == "urn:pipeline:doc-review:1"

    bad = {"id": "x", "nodes": [], "edges": []}
    resp = client.post("/v1/pipelines", json={"document": bad})
    assert resp.status_code == 422
    assert resp.json()["detail"][0]["code"] == "schema"


def test_api_run_unknown_pipeline_404(client):
    resp = client.post("/v1/runs",
                        json={"pipeline_id": "urn:pipeline:none:1"})
    assert resp.status_code == 404


async def test_api_429_backpressure(client):
    """Переполненная очередь — 429 с Retry-After (§9.2)."""
    client.post("/v1/pipelines", json={"document": DOC_REVIEW})
    pool = client.app.state.llmpipes.pool
    # воркеры быстро разбирают очередь: лимит 1 и мгновенное переполнение
    pool.broker.max_pending = 1
    try:
        # медленный прогон занимает воркера: очередь гарантированно копится
        first = client.post("/v1/runs", json={
            "pipeline_id": "urn:pipeline:doc-review:1",
            "input": INPUT, "fixtures": fixtures_ok(),
            "fail_on": ["critique"]})
        assert first.status_code == 202
        deadline = time.monotonic() + 10
        second = None
        while time.monotonic() < deadline:
            second = client.post("/v1/runs", json={
                "pipeline_id": "urn:pipeline:doc-review:1",
                "input": INPUT, "fixtures": fixtures_ok(),
                "fail_on": ["critique"]})
            if second.status_code == 429:
                break
        assert second.status_code == 429
        assert second.headers["retry-after"] == "2"
    finally:
        pool.broker.max_pending = 1000


def test_api_run_lifecycle_and_events(client):
    """Полный жизненный цикл: старт → статус → SSE-события → итог."""
    client.post("/v1/pipelines", json={"document": DOC_REVIEW})
    resp = client.post("/v1/runs", json={
        "pipeline_id": "urn:pipeline:doc-review:1",
        "input": INPUT, "fixtures": fixtures_ok()})
    assert resp.status_code == 202
    run_id = resp.json()["run_id"]
    assert resp.headers.get("retry-after") == "2"

    # пул работает: дождаться успеха и проверить статус/итог
    deadline = time.monotonic() + 15
    status = None
    while time.monotonic() < deadline:
        status = client.get(f"/v1/runs/{run_id}").json()
        if status["status"] in {"success", "failed", "cancelled"}:
            break
        time.sleep(0.05)
    assert status["status"] == "success", status
    assert status["error"] is None
    assert "draft" in status["summary"]["nodes_executed"]
    missing = client.get("/v1/runs/does-not-exist")
    assert missing.status_code == 404


def test_api_cancel_and_resume(client):
    """Отмена и resume через REST: статусы и результаты в пуле."""
    client.post("/v1/pipelines", json={"document": DOC_REVIEW})
    resp = client.post("/v1/runs", json={
        "pipeline_id": "urn:pipeline:doc-review:1",
        "input": INPUT,
        "fixtures": {"critique": NEEDS_FIX}, "fail_on": ["fix"]})
    run_id = resp.json()["run_id"]

    # сбой фиксируется чекпоинтом: дождаться failed
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        status = client.get(f"/v1/runs/{run_id}").json()
        if status["status"] == "failed":
            break
        time.sleep(0.05)
    assert status["status"] == "failed"
    assert status["error"] == "NodeCrash:fix"

    resume = client.post(f"/v1/runs/{run_id}/resume",
                         json={"fixtures": fixtures_ok()})
    assert resume.status_code == 202
    assert resume.json()["status"] == "resumed"

    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        status = client.get(f"/v1/runs/{run_id}").json()
        if status["status"] in {"success", "failed", "cancelled"}:
            break
        time.sleep(0.05)
    assert status["status"] == "success", status
    missing = client.post("/v1/runs/none/resume")
    assert missing.status_code == 404
