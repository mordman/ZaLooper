# ─────────────────────────────────────────────────────────────────────────────
# Dockerfile — API-сервис и пул воркеров Python-движка (этап 5)
# Один образ, две роли: API (uvicorn) и воркер (ENGINE, WORKERS из env)
# ─────────────────────────────────────────────────────────────────────────────
FROM python:3.12-slim

WORKDIR /engine

COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements.txt -r requirements-dev.txt

COPY llmpipes/ llmpipes/
COPY tests/ tests/

# pytest.ini нужен воркеру только для локальных прогонов; в образе —
# для smoke-проверки при старте контейнера (см. compose healthcheck)
COPY pytest.ini ./

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/engine \
    API_HOST=0.0.0.0

# сборка без примеров и схемы: сервис получает DSL через POST /v1/pipelines
EXPOSE 8000

# роль контейнера выбирает команда из compose (api | worker)
CMD ["python", "-m", "llmpipes.api"]
