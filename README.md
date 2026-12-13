# NimbusDesk support agent

Рабочий fork с решением: https://github.com/maxtimmy/mlops-hw-3-base

Учебный сервис агента поддержки для задания ML Ops: FastAPI агент, отдельный HTTP-сервис предметной области, PostgreSQL, baseline/candidate конфигурации, контрактные тесты, сценарный evaluator с изолированной временной БД и нагрузочный клиент. Отчёт содержит измерения и ограничения. Оценочные прогоны без переменных LLM являются fallback-контрактными; они не подтверждают качество настоящей модели.

## Запуск

Нужны Docker Compose v2 и свободный порт 8000. Конфигурация Compose по умолчанию безопасна для локального запуска. Для настоящей модели Bash ниже запросит ключ скрытым вводом и передаст его только процессу Compose. Не сохраняйте ключ в файлах проекта. Без ключа сервис запускается на fallback, а реальные eval/load команды откажутся маскировать его под модельный прогон.

```bash
bash -c 'read -r -s -p "Gemini API key: " LLM_API_KEY; printf "\n"; export LLM_API_KEY; docker compose up --build -d'
make health
make seed
```

Для локальных команд создайте и заполните виртуальное окружение: `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt`. `make test` автоматически использует `.venv/bin/python`, если он существует. При смене bearer-токенов передайте alice-токен команде загрузки: `make seed SEED_TOKEN=<alice-token>`.

По умолчанию можно пользоваться тестовыми токенами `local-alice`, `local-anton`, `local-olga`, `local-boris`. Перед запуском вне локального учебного стенда замените их и `POSTGRES_PASSWORD`.

Release profile: baseline-2 (`lexical`) с Gemini 3.1 Flash-Lite через OpenAI-compatible Chat Completions (`https://generativelanguage.googleapis.com/v1beta/openai`). API key выпускается в [Google AI Studio](https://aistudio.google.com/apikey); задавайте `LLM_API_KEY` через скрытый ввод, shell environment или системное хранилище секретов, не через `.env` и не Git. Без ключа health показывает `llm:not_configured`, а приложение обслуживает запросы детерминированным fallback. Обычные eval/load команды откажутся выполнять fallback под видом качества настоящей модели. API поддерживает потоковые ответы и передачу usage; бесплатный тариф предоставляет бесплатные входные и выходные токены для доступных моделей. Google указывает, что данные бесплатного тарифа могут использоваться для улучшения продуктов, поэтому не отправляйте в него конфиденциальные данные пользователей. Проверьте актуальные ограничения проекта в [AI Studio rate limits](https://aistudio.google.com/rate-limit?timeRange=last-28-days).

```bash
make test                 # контрактные проверки и негативные случаи
make eval CONFIG=baseline # настоящая LLM; 24 сценария × 2
make eval-custom CONFIG=candidate # настоящая LLM; 12 собственных сценариев × 2
make load CONFIG=baseline CONCURRENCY=1 # настоящая LLM; повторить с 4 и 8
CONTRACT_ONLY=1 make eval CONFIG=baseline # явный fallback-контрактный прогон без LLM
CONTRACT_ONLY=1 make eval-custom CONFIG=baseline
CONTRACT_ONLY=1 make load CONFIG=baseline CONCURRENCY=1
make down                 # остановка с сохранением pgdata
make clean                # docker compose down -v: удаляет БД только этого проекта
```

Каждый eval-сценарий запускается в отдельном subprocess и временной SQLite-БД; результаты JSONL содержат trace excerpt, проверку ожидаемых эффектов, состояние и эвристические метрики. Обычные `make eval`, `make eval-custom` и `make load` требуют `LLM_BASE_URL` и `LLM_MODEL`; для облачного провайдера обязателен `LLM_API_KEY`. Для изолированной проверки контрактов без реальной модели явно укажите `CONTRACT_ONLY=1`; такие результаты не оценивают качество LLM. Последние real-model результаты и прежние fallback-нагрузочные прогоны описаны раздельно в `reports/REPORT.md`.

## Контракты и ограничения

- PostgreSQL хранит документы, память, диалоги, предложения, состояние запросов и трассы. Сервис предметной области имеет отдельные таблицы учётных записей, статусов, обращений и ключей идемпотентности.
- В Compose текущие версии, tenant и роль фильтруются в Qdrant до выдачи контекста; `candidate` ранжирует multilingual FastEmbed MiniLM embeddings вместе с lexical overlap, а `baseline` использует lexical ranking. PostgreSQL хранит исходные документы и память; Qdrant — постоянный индекс фрагментов и памяти. Локальный изолированный evaluator без Docker использует hash fallback, если Qdrant не настроен.
- `POST /chat/stream` выдаёт SSE `status`, `token`, `done`/`error`. Для внешней модели используется streaming OpenAI-compatible Chat Completions. Read-only инструменты выбираются ограниченными серверными правилами намерения (`bounded-intent-rules` v2), их выбор попадает в trace; модель не задаёт URL, tenant или user ID. Без credentials для генерации применяется fallback. Default release profile — `baseline-2`; `baseline` и `candidate` оставлены для воспроизведения eval. При первом запуске Compose FastEmbed загружает модельный checkpoint и сохраняет его в volume `fastembed_cache`.
- Явная память: `POST /memory`, `PUT /memory/{key}`, `DELETE /memory/{key}`. БД — источник истины; tombstone проверяется до добавления памяти в контекст.
- `POST /proposals` не создаёт обращение. Только `POST /proposals/{proposal_id}/confirm` записывает его; идентификатор предложения привязан к пользователю. Внешний сервис ограничивает повтор ключа и отклоняет тот же ключ с другим содержимым.
- Внешняя идентичность определяется по bearer token, переданному через `TOKENS`. Вход с неправильным токеном отклоняется. Обычный пользователь читает собственные обращения; оператор — обращения своей организации.
- В рамках диалога второй одновременно активный запрос получает 409; истёкшая блокировка очищается по lease. Новые независимые диалоги выполняются параллельно до semaphore limit.
- Трассы не сохраняют bearer-токены; для настоящего provider вызова сохраняется ограниченный prompt snapshot с маскированием распространённых секретов и контактных данных, доступный только владельцу. При работе с Gemini читается финальное stream usage событие и записываются input/output tokens; бесплатный тариф не возвращает стоимость вызова. Частичный ответ при разрыве не сохраняется как завершённая реплика.
- `/trace-viewer` показывает собственные трассы пользователя по введённому bearer token; просмотр ограничен проверкой владельца в API, токен остаётся только в памяти текущей вкладки.

## Проверки

`python3 tools/validate_data.py` проверяет только целостность исходных fixtures. `.venv/bin/python -m pytest -q` проверяет прикладные контракты. Eval и custom наборы выполнены по два раза на Gemini 3.1 Flash-Lite; результаты, ограничения эвристического факто-скора и отсутствие независимой человеческой смысловой оценки описаны в `reports/REPORT.md`; настоящая LLM-нагрузка по уровням 1/4/8 тоже сохранена там и в `artifacts/`.
