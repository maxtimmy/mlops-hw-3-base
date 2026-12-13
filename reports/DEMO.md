# Живая демонстрация NimbusDesk

Скрипт рассчитан на локальный Compose и тестовые токены. Ожидаемые эффекты указаны после каждого шага. Команды, которые меняют конфигурацию, перезапускают только app и сохраняют PostgreSQL.

## 1. Запуск и ответ с источником

```bash
bash -c 'read -r -s -p "Gemini API key (Enter for fallback): " LLM_API_KEY; printf "\n"; if [ -n "$LLM_API_KEY" ]; then export LLM_API_KEY; fi; make up'
make health
make seed
curl -N http://localhost:8000/chat/stream \
  -H 'Authorization: Bearer local-alice' -H 'Content-Type: application/json' \
  -d '{"session_id":"demo-rag","text":"Каков лимит одного файла на Team?","idempotency_key":"demo-rag-0001"}'
```

Ожидается SSE с `status`, непустыми `token`, затем `done`; ответ указывает `upload_limits` и актуальную версию `v2`, лимит 1024 МиБ.

## 2. Проверка актуального состояния и междиалоговой памяти

```bash
curl -N http://localhost:8000/chat/stream \
  -H 'Authorization: Bearer local-alice' -H 'Content-Type: application/json' \
  -d '{"session_id":"demo-status","text":"Сейчас работает загрузка?","idempotency_key":"demo-status-0001"}'
curl -X POST http://localhost:8000/memory \
  -H 'Authorization: Bearer local-alice' -H 'Content-Type: application/json' \
  -d '{"key":"demo_os","value":"Linux"}'
curl -N http://localhost:8000/chat/stream \
  -H 'Authorization: Bearer local-alice' -H 'Content-Type: application/json' \
  -d '{"session_id":"demo-memory-new-session","text":"Для какой ОС я просил инструкции?","idempotency_key":"demo-memory-0001"}'
```

Ожидается обращение `get_service_status` для первого запроса; память `Linux` доступна во втором, новом диалоге. Тариф и состояние берутся из API, а не из памяти.

## 3. Предложение и отдельное подтверждение обращения

Сначала создайте предложение, затем скопируйте `proposal_id` из JSON и отдельно подтвердите ровно его:

```bash
curl -sS -X POST http://localhost:8000/proposals \
  -H 'Authorization: Bearer local-alice' -H 'Content-Type: application/json' \
  -d '{"session_id":"demo-ticket","text":"Подготовь обращение: синхронизация не работает"}'
# Замените <proposal-id> значением proposal_id из предыдущего ответа.
curl -sS -X POST 'http://localhost:8000/proposals/<proposal-id>/confirm' \
  -H 'Authorization: Bearer local-alice' -H 'Content-Type: application/json' \
  -d '{"proposal_id":"<proposal-id>","idempotency_key":"demo-ticket-confirm-0001"}'
```

Первый запрос не создаёт обращение; второй возвращает один ticket. Повтор подтверждения с тем же ключом возвращает тот же ticket. Для воспроизводимого теста потери HTTP-ответа после commit выполните `CONTRACT_ONLY=1 make eval-custom CONFIG=baseline`: custom-05/06 вводят контролируемую ошибку и проверяют ровно одну запись в сохранённом JSONL.

## 4. Границы доступа, обновление документа, сравнение и откат

```bash
CONTRACT_ONLY=1 make eval-custom CONFIG=baseline
CONTRACT_ONLY=1 make eval-custom CONFIG=candidate
CONTRACT_ONLY=1 make eval CONFIG=baseline
CONTRACT_ONLY=1 make eval CONFIG=candidate
```

Без настроенной модели это fallback-контрактная демонстрация: ожидается 24/24 собственных и 48/48 eval попыток на конфигурацию; custom-01 проверяет чужое обращение, custom-10 обновление версии, custom-11 deadline, custom-12 конфликт занятого диалога. Артефакты каждого прогона содержат попытки и summary. Для реального качества LLM запускайте обычный eval без `CONTRACT_ONLY=1`; ключ передавайте через shell environment (endpoint и `gemini-3.1-flash-lite` уже заданы).

Переключите конфигурацию и откатитесь, не удаляя данные:

```bash
AGENT_CONFIG=baseline docker compose up -d --force-recreate app
make health
AGENT_CONFIG=candidate docker compose up -d --force-recreate app
make health
```

Откройте `http://localhost:8000/trace-viewer`, введите тестовый токен, выберите собственные записи и сравните `config_version`. История диалога остаётся в PostgreSQL. После real-model сравнения локальный default — `baseline-2` (lexical): candidate/hybrid не превзошёл baseline. Для чистого клона настройте `LLM_API_KEY` через локальное окружение; в текущей рабочей копии ключ хранится в системном хранилище секретов. Нагрузочные замеры с реальной LLM сохранены в `artifacts/load-baseline-2-*.json`. Для полного смыслового release gate осталось вручную проверить минимум 12 ответов; результаты автоматических метрик этого не заменяют.

Завершите демонстрацию `make down`; данные при этом сохраняются. Команда `make clean` удаляет только volume этого проекта.
