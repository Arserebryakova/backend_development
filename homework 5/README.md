# ДЗ 5. Кэширование результатов модерации в Redis

Все команды выполняются из папки `homework 5`. Нужны Python 3.12+ и Docker Compose.

## Подготовка окружения

```bash
cd "homework 5"
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pip install --no-deps -r requirements-migrations.txt
docker compose up -d --wait
./docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Мигратор использует `psycopg2-binary` из `requirements.txt`. PostgreSQL доступен по адресу `postgresql://postgres:postgres@localhost:5435/hw`, брокер по адресу `localhost:9092`, консоль Redpanda на `http://localhost:8080`. Скрипт создаёт `moderation.requests` с тремя партициями и `moderation.requests.dlq` с одной партицией. Его можно запускать повторно.

Для другого PostgreSQL задайте `DATABASE_URL` и примените миграции командой `pgmigrate -d db -c "$DATABASE_URL" -t latest migrate`. Миграция `V002` накатывается поверх схемы ДЗ 3. Если PostgreSQL из ДЗ 3 уже работает на порту 5435, можно использовать его и поднять брокер командой `docker compose up -d --wait redpanda redpanda-console`. Адрес брокера для процессов можно переопределить через `KAFKA_BOOTSTRAP_SERVERS`.

## Запуск

В трёх отдельных терминалах из `homework 5` активируйте `.venv` и выполните по одной команде:

```bash
uvicorn main:app --reload
```

```bash
python -m jobs.outbox_relay
```

```bash
python -m jobs.moderation_worker
```

OpenAPI доступен на `http://127.0.0.1:8000/docs`.

## Проверка API

Создайте тестовое объявление и запомните `id` из результата:

```bash
docker compose exec -T postgres psql -U postgres -d hw <<'SQL'
WITH seller AS (
    INSERT INTO users (first_name, last_name, is_verified)
    VALUES ('Анна', 'Иванова', false)
    RETURNING id
)
INSERT INTO advertisements (seller_id, name, description, category, images_qty)
SELECT id, 'Велосипед', 'Городской велосипед', 2, 0
FROM seller
RETURNING id;
SQL
```

Передайте идентификатор объявления в JSON. В примере `item_id` равен `1`:

```bash
curl -i -X POST http://127.0.0.1:8000/async_predict \
  -H 'Content-Type: application/json' -d '{"item_id":1}'
```

Ответ `202 Accepted` содержит `{"task_id":1,"status":"pending"}`. Подставьте возвращённый `task_id` в запрос:

```bash
curl http://127.0.0.1:8000/moderation_result/1
```

Пока задача в очереди, `is_violation` и `error_message` равны `null`. После обработки объявления из примера результат будет `{"task_id":1,"status":"completed","is_violation":true,"error_message":null}`. Для статуса `failed` поле `error_message` содержит причину ошибки. Несуществующие объявления и задачи дают `404`, ошибки валидации дают `400`. Идентификаторы должны быть целыми числами от `1` до `2147483647`.

Синхронные `POST /predict` с данными объявления и `POST /simple_predict?item_id=1` по-прежнему возвращают булево решение. Нарушение фиксируется, если продавец не подтверждён и у объявления нет изображений.

## Доставка и аудит

API сохраняет задачу и событие outbox одной транзакцией. Relay забирает неопубликованные события через `FOR UPDATE SKIP LOCKED` и отмечает их после подтверждения от брокера. Kafka использует `item_id` как ключ. После сбоя между публикацией и коммитом PostgreSQL допускается повторная доставка.

Воркер сохраняет результат и `event_id` в одной транзакции. Временная ошибка даёт до трёх попыток с backoff и jitter. При окончательной ошибке воркер публикует исходное сообщение и сведения об ошибке в DLQ и помечает задачу `failed`, если её можно определить. Offset коммитится после сохранения результата или после публикации в DLQ и фиксации ошибки. Если одна из этих операций временно недоступна, сообщение остаётся без подтверждения. Сбой после публикации в DLQ и до коммита БД может дать повторную запись в DLQ.

После успешных ответов `/predict` и `/simple_predict` FastAPI `BackgroundTasks` дописывает решение в `logs/predictions.jsonl`. При перезапуске сразу после ответа запись аудита может потеряться, потому что фоновая функция выполняется в процессе API. Для модерации задача и событие хранятся в PostgreSQL, чтобы обработку можно было продолжить после перезапуска API или брокера.

## Мониторинг

```bash
python -m jobs.moderation_monitor
```

Скрипт добавляет одну строку JSON в `logs/moderation_monitor.log`. В ней указаны количество и возраст самых старых `pending`-задач и неопубликованных событий, количество ошибок за последний час и `alert: true`, если самая старая задача ждёт больше 600 секунд. При пустой очереди соответствующий возраст равен `null`. Если PostgreSQL недоступен, запись содержит `ok: false` и текст ошибки. `flock` пропускает запуск, если предыдущий экземпляр ещё работает.

Для cron создайте каталог `logs` командой `mkdir -p logs`, замените абсолютные пути в `jobs/crontab.example` на пути к проекту и его `.venv`, затем добавьте строку в `crontab -e`. Пример запускает монитор каждые пять минут и перенаправляет вывод процесса в `logs/moderation_monitor.cron.log`. Если нужен другой `DATABASE_URL`, задайте его также в crontab.

## Redis и закрытие объявления

В `storage/` лежат отдельные классы для PostgreSQL и Redis. Репозитории в `repositories/` решают, когда читать, заполнять и сбрасывать кэш. Время жизни ключа 10 минут покрывает повторные просмотры объявления и ограничивает расход памяти. При закрытии репозиторий сразу удаляет ключ объявления и ключи всех его задач. Блокировка по `item_id` не даёт параллельному расчёту записать устаревший результат после закрытия.

Redis доступен на `redis://localhost:6379/0`. Для другого сервера задайте `REDIS_URL` у API и воркера. Миграция V003 добавляет признак закрытия и таблицу синхронных предсказаний. Если сервисы ДЗ 4 уже запущены, достаточно поднять Redis и применить миграцию.

Вызовите команду дважды для открытого объявления. Первый расчёт занимает от 100 мс до 6 сек. Повторный запрос читает Redis. После истечения TTL в 10 минут репозиторий может восстановить сохранённое решение из PostgreSQL.

```bash
time curl -X POST 'http://localhost:8000/simple_predict?item_id=1'
curl -i -X POST 'http://localhost:8000/close?item_id=1'
```

Закрытие возвращает 204, удаляет синхронное предсказание и все задачи объявления из PostgreSQL и Redis. Повторное закрытие также возвращает 204. Запрос результата удалённой задачи и модерация закрытого объявления возвращают 404. При изменении статуса задачи воркер сбрасывает её кэш.

## Тесты

```bash
pytest -m "not integration"
docker compose up -d --wait postgres redis
pytest -m integration
```

Интеграционные тесты создают временную базу и используют собственный префикс ключей Redis. Адреса тестовых серверов задаются через `TEST_DATABASE_URL` и `TEST_REDIS_URL`.
