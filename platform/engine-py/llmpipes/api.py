"""REST API платформы (план, §3 API-уровень, этап 5): прогоны и SSE.

Тонкий слой над WorkerPool: обработчик превращает запрос в задачу
и кладёт её в очередь брокера — бизнес-логики здесь нет (§3, §4).
Маршруты собраны в APIRouter и монтируются create_app(...), поэтому
каждое приложение (тесты, uvicorn) получает один и тот же набор;
состояние берётся из request.app.state.llmpipes.

Маршруты:
  POST /v1/pipelines              — опубликовать документ DSL (валидация);
  POST /v1/runs                   — поставить прогон в очередь (429 при
                                    переполнении — бэкпрессура §9.2);
  POST /v1/runs/{id}/resume       — возобновить сбойный прогон (§8.4);
  POST /v1/runs/{id}/cancel       — кооперативная отмена (§9.2);
  GET  /v1/runs/{id}              — статус и результат прогона;
  GET  /v1/runs/{id}/events       — SSE-поток событий трассы (§3).

Запуск: python3 -m llmpipes.api  (uvicorn; переменная RABBITMQ_URL задаёт
боевой брокер, без неё — in-process, что достаточно для локальной работы
и CI без RabbitMQ).
"""
from __future__ import annotations

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from fastapi import APIRouter, FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from .broker import TaskQueueFull, broker_from_config
from .checkpoints import MemoryCheckpointer
from .validate import compile_spec, validate_document
from .worker import WorkerPool

RETRY_AFTER_SECONDS = "2"


def _too_many_requests() -> HTTPException:
    """429 с заголовком Retry-After — бэкпрессура (§9.2)."""
    return HTTPException(status_code=429,
                         detail="очередь задач переполнена; повторите позже",
                         headers={"Retry-After": RETRY_AFTER_SECONDS})


class PipelineIn(BaseModel):
    """Документ DSL для публикации (листинги 1-2 плана)."""

    document: dict = Field(description="Документ конвейера (JSON-DSL §5)")


class RunIn(BaseModel):
    """Запрос прогона опубликованного конвейера."""

    pipeline_id: str
    input: dict = Field(default_factory=dict,
                        description="Вход прогона: {{input.*}}")
    fixtures: dict | None = Field(default=None,
                                  description="Сценарные ответы EchoMock (§8.3)")
    fail_on: list[str] | None = Field(
        default=None, description="Узлы с эмулированным сбоем (для CI)")


class ResumeIn(BaseModel):
    """Тело возобновления: только сценарные ответы EchoMock (§8.4)."""

    fixtures: dict | None = Field(default=None,
                                  description="Новые фикстуры EchoMock")


@dataclass
class AppState:
    """Зависимости API: пул воркеров и записи о прогонах."""

    pool: WorkerPool
    statuses: dict = field(default_factory=dict)     # run_id → последняя запись


def _state(request: Request) -> AppState:
    return request.app.state.llmpipes


def new_run_id() -> str:
    """Идентификатор прогона: короткий, с читаемым префиксом."""
    return "r" + uuid.uuid4().hex[:11]


def create_app(broker_url: str | None = None, workers: int = 4,
                max_pending: int = 1000, engine: str = "core") -> FastAPI:
    """Собрать приложение: пул воркеров живёт в lifespan (start/stop).

    TestClient и uvicorn запускают lifespan автоматически, поэтому
    REST-запросы обрабатываются живым пулом и в тестах, и в бою.
    """
    broker = broker_from_config(broker_url, max_pending=max_pending)
    pool = WorkerPool(broker=broker, checkpointer=MemoryCheckpointer(),
                      pipelines={}, workers=workers, engine=engine)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await pool.start()
        try:
            yield
        finally:
            await pool.stop()

    app = FastAPI(title="LLM Pipelines Platform", version="1.1",
                  description="API прогонов конвейеров: REST + SSE (этап 5)",
                  lifespan=lifespan)
    app.include_router(router)
    app.state.llmpipes = AppState(pool=pool)
    # редактор (этап 6) ходит в API из браузера — с иного источника
    app.add_middleware(
        CORSMiddleware,
        allow_origins=os.environ.get("API_CORS_ORIGINS", "*").split(","),
        allow_methods=["*"], allow_headers=["*"])
    return app


router = APIRouter()


# ── Публикация конвейеров ──────────────────────────────────────────────────

@router.post("/v1/pipelines", status_code=201)
async def publish_pipeline(body: PipelineIn, request: Request) -> dict:
    """Опубликовать конвейер: валидация схемы и семантики (§10.2)."""
    result = validate_document(body.document)
    if not result.ok:
        raise HTTPException(
            status_code=422,
            detail=[{"code": e.code.value, "path": e.path,
                     "message": e.message} for e in result.errors])
    spec = compile_spec(body.document)
    state = _state(request)
    state.pool.pipelines[spec.id] = body.document
    return {"pipeline_id": spec.id, "name": spec.name,
            "nodes": len(spec.nodes), "edges": len(spec.edges)}


# ── Прогоны ────────────────────────────────────────────────────────────────

@router.post("/v1/runs", status_code=202)
async def start_run(body: RunIn, request: Request,
                    response: Response) -> dict:
    """Поставить прогон в очередь; 429 + Retry-After при переполнении (§9.2)."""
    state = _state(request)
    if body.pipeline_id not in state.pool.pipelines:
        raise HTTPException(status_code=404,
                            detail=f"конвейер {body.pipeline_id!r} не опубликован")
    task = state.pool.submit("run", new_run_id(),
                             {"pipeline_id": body.pipeline_id,
                              "input": body.input,
                              "fixtures": body.fixtures or {},
                              "fail_on": body.fail_on or []})
    try:
        await state.pool.broker.publish_task(task)
    except TaskQueueFull:
        raise _too_many_requests() from None
    response.headers["Retry-After"] = RETRY_AFTER_SECONDS
    state.statuses[task.run_id] = {"run_id": task.run_id,
                                   "pipeline_id": body.pipeline_id,
                                   "status": "queued",
                                   "fixtures": body.fixtures or {}}
    return {"run_id": task.run_id, "status": "queued"}


@router.post("/v1/runs/{run_id}/resume", status_code=202)
async def resume_run(run_id: str, request: Request,
                     body: ResumeIn | None = None) -> dict:
    """Возобновить сбойный/отменённый прогон по чекпоинту (§8.4).

    Тело опционально: без него прогон продолжается с прежними фикстурами
    EchoMock; новые fixtures переопределяют сценарий для оставшихся узлов.
    """
    state = _state(request)
    if run_id not in state.statuses:
        raise HTTPException(status_code=404,
                            detail=f"прогон {run_id!r} не найден")
    fixtures = (body.fixtures if body is not None and body.fixtures is not None
                else state.statuses[run_id].get("fixtures", {}))
    task = state.pool.submit("run", run_id,
                             {"pipeline_id": state.statuses[run_id].get(
                                 "pipeline_id", ""),
                              "resume": True,
                              "fixtures": fixtures})
    try:
        await state.pool.broker.publish_task(task)
    except TaskQueueFull:
        raise _too_many_requests() from None
    state.statuses[run_id]["fixtures"] = fixtures
    state.statuses[run_id]["status"] = "resumed"
    # прежний итог (сбой/отмена) недействителен: прогон продолжается
    state.pool.results.pop(run_id, None)
    state.pool.cancelled.discard(run_id)
    return {"run_id": run_id, "status": "resumed"}


@router.post("/v1/runs/{run_id}/cancel", status_code=202)
async def cancel_run(run_id: str, request: Request) -> dict:
    """Кооперативная отмена: флаг поднимается, воркер завершит прогон (§9.2)."""
    state = _state(request)
    if run_id not in state.statuses:
        raise HTTPException(status_code=404,
                            detail=f"прогон {run_id!r} не найден")
    task = state.pool.submit("cancel", run_id, {"target": run_id})
    await state.pool.broker.publish_task(task)
    state.statuses[run_id]["status"] = "cancelling"
    return {"run_id": run_id, "status": "cancelling"}


@router.get("/v1/runs/{run_id}")
async def run_status(run_id: str, request: Request) -> dict:
    """Статус прогона: queued | running | success | failed | cancelled."""
    state = _state(request)
    if run_id not in state.statuses:
        raise HTTPException(status_code=404,
                            detail=f"прогон {run_id!r} не найден")
    info = dict(state.statuses[run_id])
    result = state.pool.results.get(run_id)
    if result is not None:
        info.update(status=result.status, error=result.error,
                    summary=result.summary)
    return info


@router.get("/v1/runs/{run_id}/events")
async def run_events(run_id: str, request: Request) -> StreamingResponse:
    """SSE-поток событий прогона: трасса в реальном времени (§3)."""
    state = _state(request)
    if run_id not in state.statuses:
        raise HTTPException(status_code=404,
                            detail=f"прогон {run_id!r} не найден")
    broker = state.pool.broker
    if not hasattr(broker, "subscribe"):
        raise HTTPException(
            status_code=501,
            detail="SSE поддержан in-process брокером; задайте RABBITMQ_URL "
                   "для боевого fanout-обменника")

    async def stream():
        sub = broker.subscribe()
        terminal = {"run_finished"}
        finished = False
        while not finished:
            try:
                event = await asyncio.wait_for(sub.get(), timeout=15)
            except TimeoutError:
                yield ": keep-alive\n\n"        # комментарий SSE — heartbeat
                continue
            if event.get("run_id") not in (run_id, None):
                continue
            payload = json.dumps(event, ensure_ascii=False)
            yield f"data: {payload}\n\n"
            if event.get("type") in terminal:
                finished = True
        yield "data: {\"type\": \"stream_closed\"}\n\n"

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache"})


app = create_app()


def main() -> None:
    """Точка входа uvicorn: python3 -m llmpipes.api."""
    import os

    import uvicorn
    application = create_app(
        broker_url=os.environ.get("RABBITMQ_URL") or None,
        workers=int(os.environ.get("WORKERS", "4")),
        max_pending=int(os.environ.get("MAX_PENDING", "1000")),
        engine=os.environ.get("ENGINE", "core"))
    uvicorn.run(application, host=os.environ.get("API_HOST", "0.0.0.0"),
                port=int(os.environ.get("API_PORT", "8000")))


if __name__ == "__main__":
    main()
