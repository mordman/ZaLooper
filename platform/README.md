# LLM Pipelines Platform

Платформа визуальной сборки и исполнения LLM-конвейеров: визуальный редактор
(план — [LLM_Pipeline_Plan_v1.1.md](../docs/plan/LLM_Pipeline_Plan_v1.1.md)),
единый JSON-DSL, два движка исполнения (Python на LangChain + LangGraph и C# на
.NET 10 с Microsoft.Extensions.AI), брокер RabbitMQ, MCP-интеграции, мок-провайдер
EchoMock, память на pgvector и журнал изменений в Git.

> Статус: этапы 1–6 дорожной карты — каркас, DSL с валидатором, ядро dry-run
> с петлями и чекпоинтами, LangGraph-компиляция, C#-движок .NET 10, слой
> API/очередей (REST + SSE, RabbitMQ/in-process, пул воркеров, отмена,
> бэкпрессура 429) и редактор с CLI (холст узлов/рёбер, автосохранение,
> визуальный тест на EchoMock; 86 pytest + 19 xUnit).
> План и проектная документация: `docs/plan/LLM_Pipeline_Plan_v1.1.md`
> (авторитетный источник — DOCX/PDF в рабочем каталоге проекта).

## Структура репозитория

```
platform/
├── deploy/               # скрипты установки и развёртывания (этапы 1 и 5)
│   ├── docker-compose.yml
│   ├── install.sh
│   ├── .env.example
├── schemas/              # JSON-схема DSL конвейера
│   └── pipeline.schema.json
├── examples/             # примеры конвейеров
│   ├── doc-review.json        # листинг 1: петля «эскиз → критика → доработка»
│   └── code-review.json       # листинг 2: MCP, память, журнал изменений
├── engine-py/            # Python-движок (LangChain + LangGraph)
│   ├── llmpipes/         # ядро: валидатор, реестр, EchoMock, исполнитель,
│   │                     #        чекпоинты, компиляция в LangGraph (§7.2),
│   │                     #        брокер, пул воркеров, REST API и CLI
│   └── tests/            # pytest: схема + ядро + чекпоинты + эквивалентность
├── editor/               # визуальный редактор (этап 6): самодостаточный
│   └── index.html        #        прототип холста — React Flow на боевой сборке
├── engine-dotnet/        # C#-движок (.NET 10) — этап 4: домен, DSL, EchoMock,
│   └──                   #        исполнитель с чекпоинтами + xUnit (§7.2)
└── .github/workflows/    # CI: ruff + pytest + smoke REST API + dotnet build/test
```

## DSL: краткая справка

Конвейер — ориентированный граф: `nodes` (шаги) и `edges` (переходы). У каждого
узла — тип обработчика и псевдоним модели из реестра. Три декларативных блока
верхнего уровня подключают интеграции: `mcp_servers` (белый список MCP-серверов),
`memory` (политика памяти между прогонами) и `change_journal` (фиксация изменений
в Git-репозитории ZaLooper).

```json
{
  "schema_version": "1.1",
  "id": "urn:pipeline:doc-review:1",
  "nodes": [
    { "id": "draft", "type": "llm", "model": "author-strong",
      "prompt": "Черновик ответа по документу: {{input.document}}" }
  ],
  "edges": [
    { "from": "START", "to": "draft" },
    { "from": "draft", "to": "END" }
  ]
}
```

Полная схема: [`schemas/pipeline.schema.json`](schemas/pipeline.schema.json).
Примеры: [`examples/`](examples/).

## Валидация конвейера

```bash
cd platform/engine-py
python3 -m llmpipes.validate ../../examples/doc-review.json
```

Валидатор проверяет: структуру по JSON-схеме, достижимость END, отсутствие
недостижимых узлов, лимит итераций у каждой петли, непересекающиеся условия
условных рёбер, существование источников всех подстановок `{{...}}` и
инструменты MCP-узлов по белому списку.

## Dry-run: визуальный тест без токенов (§8.3)

```bash
cd platform/engine-py
# фикстуры: {id узла: сценарный ответ} — детерминированный прогон
echo '{"critique": "{\"verdict\": \"approved\", \"notes\": \"ок\"}"}' > /tmp/fx.json
python3 -m llmpipes.dryrun ../examples/doc-review.json \
  ../examples/doc-review.input.json --fixtures /tmp/fx.json
```

Исполнитель графа (пока на EchoMock) прогоняет конвейер от START до END:
условные рёбра, петли с лимитом `max_iterations` (§5.4: после исчерпания
лимита ребро перестаёт выполняться — обходная ветка либо `LoopLimitExceeded`),
бюджет токенов `budget_tokens` и события трассы `run_started / node_started /
node_finished / edge_taken / edge_skipped / loop_iteration / loop_guard /
node_failed / run_resumed / run_finished` — та же структура событий, что будет
у боевого движка на LangGraph, поэтому редактор подсвечивает узлы одинаково в
обоих режимах. Тупик без маршрута к END завершается ошибкой `DeadEnd`.

## Чекпоинты и возобновление после сбоя (§8.4)

Снимок прогона сохраняется после каждого узла; при сбое узла (`NodeCrash`)
или исчерпании бюджета (`TokenBudgetExceeded`) прогон возобновляется
с места сбоя без повторения готовых узлов — счётчики петель и потраченные
токены переживают перезапуск:

```bash
cd platform/engine-py
# прогон со сбоем узла fix — код 1, чекпоинт в /tmp/cp
python3 -m llmpipes.dryrun ../examples/doc-review.json \
  ../examples/doc-review.input.json --fixtures /tmp/fx.json \
  --checkpoints /tmp/cp --run-id demo --fail-on fix
# устранили сбой — продолжаем с того же места
python3 -m llmpipes.dryrun ../examples/doc-review.json \
  --checkpoints /tmp/cp --resume demo --fixtures /tmp/fx.json
```

Хранилище абстрагировано протоколом `Checkpointer`: в памяти (тесты,
редактор), файлы JSON (CLI) и PostgreSQL (этап 5, API и очереди). Снимок
совместим только с неизменившейся схемой конвейера — слепок рёбер
проверяется при возобновлении.

## Два движка, один DSL (§7.2, этапы 3–4)

Тот же JSON-DSL исполняется двумя способами с идентичной семантикой —
рёбра оцениваются при завершении узла-источника, петли по §5.4, бюджет,
события трассы:

- **Python:** `llmpipes.runner.GraphRunner` — ядро dry-run и визуального
  теста; `llmpipes.graph_compile.compile_to_langgraph` — компиляция в
  LangGraph StateGraph (боевой путь: шлюзы LangChain, чекпоинтеры
  MemorySaver/SqliteSaver/PostgresSaver, возобновление по thread_id);
- **C# (.NET 10):** `LlmPipes.Core` — порт ядра: домен, парсер DSL,
  семантический валидатор, EchoMock, исполнитель с чекпоинтами
  (интерфейс `ILLMGateway` — точка подключения `IChatClient`
  из Microsoft.Extensions.AI на этапе 5).

Эквивалентность закреплена контрактными тестами: листинги 1–2 плана
(`examples/doc-review.json`, `examples/code-review.json`) дают в обоих
движках одинаковые статусы, последовательности узлов, счётчики итераций,
потраченные токены и порядок событий — 64 pytest + 19 xUnit.

```bash
cd platform/engine-dotnet
dotnet build --nologo && dotnet test --no-build --nologo   # C#-движок
```

## Установка (этап 1: инфраструктурный контур)

```bash
bash deploy/install.sh   # поднимает postgres, redis, rabbitmq (пароль задаётся в .env)
```

API, воркеры и редактор подключаются к стеку на этапах 3–6 дорожной карты.

## Лицензии

Собственный код — MIT. Внешние зависимости сохраняют свои лицензии:
LangChain/LangGraph (MIT), RabbitMQ (MPL 2.0), DevExtreme (коммерческая
подписка, только UI-слой), OpenCode (MIT).
