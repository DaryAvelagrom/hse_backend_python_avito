# Асинхронная модерация объявлений

Выполняйте команды из каталога `homework_3`.

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
./docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Запустите каждый процесс в отдельном терминале с активированным виртуальным окружением.

| Процесс | Команда |
| --- | --- |
| API | `uvicorn main:app` |
| Relay | `python -m jobs.outbox_relay` |
| Воркер | `python -m jobs.moderation_worker` |

По умолчанию PostgreSQL доступен на `localhost:5435`, Kafka на `localhost:9092`, а Redpanda Console на `http://localhost:8080`. Для другой конфигурации задайте `DATABASE_URL` и `KAFKA_BOOTSTRAP_SERVERS`. При миграции по другому адресу передайте строку подключения через `pgmigrate -d db -c "$DATABASE_URL" -t latest migrate`.

Передайте существующий `item_id` в теле `POST /async_predict`. Используйте полученный `task_id` в `GET /moderation_result/{task_id}`, чтобы узнать статус и результат.

## Мониторинг

Для ручной проверки выполните `python -m jobs.moderation_monitor`. Для запуска каждые пять минут создайте каталог `logs`, подставьте абсолютные пути в `jobs/crontab.example` и добавьте запись в crontab. JSON-метрики появляются в `logs/moderation_monitor.log`.

## Аудит

Если сервис перезапустится после ответа и до выполнения `BackgroundTasks`, запись в `logs/predictions.jsonl` может потеряться. Задачи модерации и события outbox сохраняются в общей транзакции до ответа, чтобы relay мог доставить их после перезапуска.

На macOS при ошибке загрузки `libpq` переустановите бинарный драйвер в активированном окружении командой `python -m pip install --force-reinstall --no-deps "psycopg2-binary>=2.9,<3.0"` и повторите миграцию.

## Тесты

После запуска PostgreSQL выполните `python -m pytest -q`. Тесты используют отдельные временные схемы и мокают Kafka. При необходимости задайте `TEST_DATABASE_URL` для соединений тестовых сценариев и `DATABASE_URL` для проверки запуска пула API.
