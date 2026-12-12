# ДЗ 4. Асинхронная модерация объявлений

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

## Бонусы ДЗ 4

### Очистка outbox

`python -m jobs.outbox_cleanup` удаляет публикации старше суток и отметки об обработке старше семи дней. Непубликованные события остаются в outbox. Пример cron запускает очистку ежедневно в 03:15. PostgreSQL advisory lock позволяет запускать очистку с нескольких машин и пропускает запуск, если другой экземпляр уже работает.

### Остановка и масштабирование воркера

Запустите `python -m jobs.moderation_worker` в трёх терминалах после создания топиков. Все процессы присоединяются к группе `moderation-worker`. В Redpanda Console откройте **Consumer Groups → moderation-worker → Members** и проверьте, что при стабильной группе каждому участнику назначена одна из трёх партиций топика `moderation.requests`.

Для одного объявления порядок чтения сохраняется по Kafka offset: строковый `item_id` служит ключом, поэтому события попадают в одну партицию, которую в группе читает один воркер. Это порядок публикации в Kafka. При параллельной работе нескольких relay с `SKIP LOCKED` порядок создания задач в PostgreSQL может отличаться от порядка публикации.

При `SIGTERM` или `SIGINT` воркер завершает текущее сообщение, коммитит его offset и закрывает consumer и producer. Ошибка обработки или коммита оставляет сообщение доступным для повторной доставки.

## ДЗ 5. Кэш результатов и закрытие объявлений

Общий запуск `docker compose up -d --wait` поднимает и Redis. API подключается к `redis://localhost:6379/0` по умолчанию. Другой адрес можно задать через `REDIS_URL`. Миграция V003 добавляет `items.is_closed` со значением `false` для существующих объявлений.

`GET /moderation_result/{task_id}` сначала проверяет Redis. При промахе API читает PostgreSQL и сохраняет завершённый или ошибочный результат на пять минут. Статус `pending` читается из PostgreSQL, чтобы результат был виден сразу после записи воркером. Оценка объявления имитирует работу модели с задержкой от 100 мс до 6 с.

`POST /close?item_id=123` закрывает объявление, удаляет его задачи модерации из PostgreSQL и сразу удаляет их ключи из Redis. Для закрытого объявления повторное закрытие возвращает 204, а новые запросы на модерацию по его ID и запросы удалённых результатов возвращают 404. При ошибке инвалидации API возвращает 503 и откатывает закрытие.

```sh
python -m pytest -m "not integration"
python -m pytest -m integration
```

Интеграционным тестам нужны PostgreSQL и Redis. Тесты используют временные схемы PostgreSQL и уникальные префиксы Redis. Для отдельных тестовых экземпляров задайте `TEST_DATABASE_URL` и `TEST_REDIS_URL`. Проверка запуска пула API использует `DATABASE_URL`. Kafka в тестах замокана.
