# ZaLooper/Meander

Журнал изменений платформы визуальной сборки и исполнения LLM-конвейеров. Здесь
версионируются план и документация платформы, а после запуска разработки — версии DSL
конвейеров, артефакты прогонов и правки кода, вносимые агентами (ветки `runs/<id>`,
коммиты в формате conventional commits, pull request по завершении прогона).

## Текущее состояние

- **14.12.2026 — план платформы v1.1** (статус: на утверждение):
  [docs/plan/LLM_Pipeline_Plan_v1.1.md](docs/plan/LLM_Pipeline_Plan_v1.1.md).
  Изменения относительно v1.0 — в [docs/plan/CHANGELOG.md](docs/plan/CHANGELOG.md).

## Структура

| Путь | Назначение |
| --- | --- |
| `docs/plan/LLM_Pipeline_Plan_v1.1.md` | Полный план платформы (Markdown; авторитетный источник — DOCX/PDF) |
| `docs/plan/CHANGELOG.md` | История версий плана |

## Ключевые решения плана v1.1

- **Движки:** Python (LangChain + LangGraph) и C# (.NET 10, Microsoft.Extensions.AI) —
  единый JSON-DSL, контрактные тесты эквивалентности
- **Брокер:** RabbitMQ (сравнение с NATS и Kafka — в плане, §3)
- **Инструменты:** MCP (Model Context Protocol) — платформа и клиент, и сервер
- **Агентский харнес:** OpenCode (сравнение с Oh My Pi, DeepSeek Harness, Cline — §8.2)
- **Мок-провайдер EchoMock:** визуальные тесты конвейеров без траты токенов
- **Клиент:** React Flow (холст) + DevExpress DevExtreme / DevExpress MVC (оболочка, формы)
- **Память и статус:** чекпоинты, автосохранение редактора, PostgreSQL + pgvector,
  сессии харнеса в SQLite
- **Журнал изменений:** этот репозиторий (ZaLooper)

Рабочие файлы плана (DOCX/PDF) и генератор документа ведутся вне репозитория;
Markdown-версия обновляется при каждой ревизии плана.
