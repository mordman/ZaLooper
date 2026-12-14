#!/usr/bin/env bash
# deploy/install.sh — быстрая установка платформы LLM-конвейеров (этап 1)
# Поднимает инфраструктурный контур: PostgreSQL, Redis, RabbitMQ.
set -euo pipefail

cd "$(dirname "$0")"

command -v docker >/dev/null || { echo "Нужен Docker 24+"; exit 1; }
docker compose version >/dev/null || { echo "Нужен Compose v2"; exit 1; }

test -f ../.env || { cp .env.example ../.env; echo "Создан ../.env — задайте пароли"; }

# Ключ OPENAI_API_KEY нужен только для боевых моделей;
# визуальный тест и dry-run работают на EchoMock без ключа (раздел 8.3 плана)
docker compose --env-file ../.env up -d postgres redis rabbitmq
docker compose --env-file ../.env ps --format 'table {{.Name}}\t{{.Status}}'

echo
echo "RabbitMQ UI:  http://localhost:15672  (${RABBITMQ_USER:-llmpipes})"
echo "PostgreSQL:   localhost:5432"
echo "Redis:        localhost:6379"
