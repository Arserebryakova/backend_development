# Итоговый проект. Сервис модерации объявлений

Сервис проверяет объявления двумя способами. Если нужен ответ сразу, передайте данные в `/predict` или номер объявления в `/simple_predict`. Для фоновой проверки отправьте `item_id` в `/async_predict` и получите результат по `task_id`.

[Скринкаст](docs/demo.mp4) · [Нагрузочные тесты](#нагрузочное-тестирование) · [SLO](SLO.md) · [Сработавший алерт](docs/alert.png) · [Сквозной trace_id](#сквозной-trace_id)

## Запуск

Нужны Python 3.12+, Docker Compose v2 и bash или zsh. Начните в корне репозитория. После перехода в `final project` все команды выполняются из этой папки. Если уже запускали ДЗ 3–6, сначала освободите занятые ими порты.

```bash
cd "final project"
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pip install --no-deps -r requirements-migrations.txt

docker compose up -d --wait
./docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
python -m scripts.seed
```

Мигратор ставится отдельно, его зависимости и `psycopg2-binary` уже есть в `requirements.txt`. Скрипт создаёт продавца и 1000 открытых объявлений, выводит первый `item_id` и сохраняет идентификаторы в `load/items.json`. В примерах используются номера из пустой базы. При повторном запуске подставьте свои.

В трёх терминалах откройте `final project`, выполните `source .venv/bin/activate` и запустите по одной команде.

```bash
python -m uvicorn main:app --host 0.0.0.0 --port 8000
```

```bash
python -m jobs.outbox_relay
```

```bash
python -m workers.moderation_worker
```

Откройте [Swagger UI](http://localhost:8000/docs) и [консоль Redpanda](http://localhost:8080). Контейнеры Prometheus и k6 обращаются к процессам на хосте через `host.docker.internal`. Привязка API и портов метрик к `0.0.0.0` рассчитана на локальное окружение в доверенной сети.

### Настройки

Значения читаются из окружения при запуске. Для другой базы примените миграции командой `pgmigrate -d db -c "$DATABASE_URL" -t latest migrate`. Для API и фоновых процессов укажите одинаковые адреса.

| Переменная | Значение по умолчанию | Для чего нужна |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5435/hw` | PostgreSQL |
| `REDIS_URL` | `redis://localhost:6379/0` | Кэш |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Брокер |
| `KAFKA_GROUP_ID` | `moderation-worker` | Группа воркеров |
| `METRICS_HOST` | `0.0.0.0` | Интерфейс для метрик relay и воркера |
| `WORKER_METRICS_PORT`, `RELAY_METRICS_PORT` | `8001`, `8002` | Порты метрик |
| `MODEL_DELAY_MIN_S`, `MODEL_DELAY_MAX_S` | `0.1`, `0.3` | Границы задержки в секундах |
| `MODEL_FAILURE_RATE` | `0` | Вероятность ошибки от 0 до 1 |
| `MODEL_TIMEOUT_S` | `3` | Таймаут одного расчёта |
| `MODEL_MAX_CONCURRENCY` | `16` | Общий лимит двух синхронных ручек на процесс. Ноль отключает лимит |
| `MODEL_QUEUE_TIMEOUT_S` | `0.05` | Сколько секунд ждать свободное место |
| `SHUTDOWN_TIMEOUT_S` | `30` | Сколько секунд дать воркеру на завершение |
| `RETENTION_DAYS` | `14` | Срок хранения опубликованных событий и отметок обработки |

## Проверка HTTP API

Нарушение есть, когда продавец не подтверждён и у объявления нет фотографий. Обе синхронные ручки возвращают JSON `true` или `false`. Успешные ответы попадают в `logs/predictions.jsonl` через FastAPI BackgroundTasks.

```bash
curl -i -X POST http://localhost:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{"seller_id":1,"is_verified_seller":false,"item_id":10000009,"name":"Велосипед","description":"Городской велосипед","category":2,"images_qty":0}'

time curl -i -X POST 'http://localhost:8000/simple_predict?item_id=1'
time curl -i -X POST 'http://localhost:8000/simple_predict?item_id=1'
docker compose exec -T redis redis-cli GET moderation:v1:item:1
docker compose exec -T redis redis-cli TTL moderation:v1:item:1
```

При первом запросе к `/simple_predict` объявление и данные продавца загружаются одним `JOIN`. Повторный запрос читает Redis. TTL в 10 минут покрывает повторные просмотры и ограничивает расход памяти. Статус `pending` живёт 2 секунды, так как воркер может закончить расчёт в любой момент. При смене статуса воркер удаляет ключ задачи. После истечения TTL готовое решение можно восстановить из PostgreSQL без повторного вызова модели.

В `/predict` кэш используется только при совпадении признаков модели. При их изменении сервис пересчитывает и обновляет решение. Пока модель работает, соединение с базой свободно. Перед сохранением сервис ещё раз проверяет, не закрыто ли объявление. Для синхронных запросов запускайте один процесс API, поскольку блокировки по `item_id` и список неудачных инвалидаций локальны для процесса.

## Сквозной trace_id

```bash
curl -i -X POST http://localhost:8000/async_predict \
  -H 'Content-Type: application/json' -H 'X-Request-ID: final-bike-01' \
  -d '{"item_id":1}'
```

В проверочном запуске API вернул `202 Accepted`, `X-Request-ID: final-bike-01` и `{"task_id":1,"status":"pending"}`. Если заголовок отсутствует, middleware создаёт идентификатор. API хранит его в `ContextVar` и записывает в `outbox.trace_id` в одной транзакции с задачей. Relay передаёт его в заголовке Kafka. Воркер восстанавливает контекст на время обработки, включая повторы и DLQ. В лейблах метрик идентификаторов запросов нет.

```bash
python -m scripts.inspect_event final-bike-01
curl -i http://localhost:8000/moderation_result/1
grep 'final-bike-01' logs/api.log logs/relay.log logs/worker.log
```

Скрипт читает до 50 последних сообщений из каждой партиции без вступления в группу воркеров. В этом запуске событие пришло в партицию 0 с offset 0. В ответе на запрос результата получили `{"task_id":1,"status":"completed","is_violation":true,"error_message":null}`.

```text
logs/api.log:{"timestamp": "2026-12-21T10:18:42.326600+00:00", "level": "INFO", "trace_id": "final-bike-01", "message": "POST /async_predict 202"}
logs/relay.log:{"timestamp": "2026-12-21T10:18:42.667053+00:00", "level": "INFO", "trace_id": "final-bike-01", "message": "Published event 291aae4c-bceb-47d2-92c4-ac8aa6983950 to moderation.requests"}
logs/worker.log:{"timestamp": "2026-12-21T10:18:44.190364+00:00", "level": "INFO", "trace_id": "final-bike-01", "message": "Completed task 1, event 291aae4c-bceb-47d2-92c4-ac8aa6983950"}
```

После проверки можно закрыть объявление. Закрытие удаляет из PostgreSQL и Redis синхронное решение и все связанные задачи. Первый и повторный вызов для существующего объявления дают `204`. Запрос удалённой задачи и новая модерация закрытого объявления дают `404`. Некорректные данные дают `400`.

```bash
curl -i -X POST 'http://localhost:8000/close?item_id=1'
curl -i http://localhost:8000/moderation_result/1
```

## Фоновые процессы

Relay выбирает до 50 событий с `FOR UPDATE SKIP LOCKED`. После подтверждения брокера он выставляет `published_at`. Сбой между публикацией и фиксацией транзакции может привести к повторной доставке. Воркер фиксирует `event_id` в `processed_events` и результат в одной транзакции. Только потом он подтверждает offset. Небольшой LRU дополнительно отсекает повторное чтение того же offset внутри процесса.

Временные ошибки допускают три попытки с паузами 0,5 и 1 секунда плюс случайная добавка до 250 мс. При постоянной ошибке или исчерпании попыток воркер отправляет сообщение в `moderation.requests.dlq`. Если отправка не удалась, транзакция откатывается, offset остаётся неподтверждённым.

Топик `moderation.requests` разбит на три партиции. Для второго и третьего воркеров используйте ту же группу и разные порты. Для сбора метрик всех экземпляров добавьте `host.docker.internal:8003` и `host.docker.internal:8004` в список `targets` для `worker` в [конфигурации Prometheus](observability/prometheus/prometheus.yml) и перезапустите Prometheus.

```bash
WORKER_METRICS_PORT=8003 python -m workers.moderation_worker
WORKER_METRICS_PORT=8004 python -m workers.moderation_worker
```

При `SIGINT` или `SIGTERM` воркер перестаёт брать новые сообщения и завершает текущее. Если время вышло, Kafka сможет доставить неподтверждённое сообщение повторно. В отдельном прогоне два воркера обработали 10 задач, распределив их по 7 и 3. Сообщение с некорректным JSON попало в DLQ с исходным заголовком `trace_id`. При проверке остановки во время работы модели задача № 4 перешла из `pending` в `completed` до выхода воркера из группы.

### Cron

```bash
python -m jobs.moderation_monitor
python -m jobs.cleanup
tail -n 1 logs/moderation_monitor.log
tail -n 1 logs/cleanup.log
```

Для запуска по расписанию замените `PROJECT` в [jobs/crontab.example](jobs/crontab.example) на абсолютный путь к `final project` и добавьте строки через `crontab -e`. При нестандартном адресе базы задайте там же `DATABASE_URL`.

Каждые 5 минут монитор считает ожидающие задачи, неотправленные события, их максимальный возраст и число ошибок за час. При ожидании дольше 600 секунд он пишет `alert=true`. В 03:15 очистка удаляет старые записи из `processed_events` и только опубликованные события из `outbox`. Срок в 14 дней оставляет запас для повторной доставки. При увеличении срока хранения сообщений Kafka увеличьте и `RETENTION_DAYS`. Блокировка `pg_try_advisory_xact_lock` действует на все экземпляры с одной базой и снимается при завершении транзакции.

## Мониторинг и отказоустойчивость

```bash
curl -i http://localhost:8000/health/live
curl -i http://localhost:8000/health/ready
curl -s http://localhost:8000/metrics | grep -E '^(model_in_flight|model_rejected_total|cache_requests_total)'
```

`/health/live` проверяет процесс. `/health/ready` опрашивает PostgreSQL и Redis параллельно. Ожидание соединения из пула ограничено 250 мс, таймаут операции Redis составляет 150 мс. При недоступной базе готовность возвращает `503`. При сбое Redis ответ готовности остаётся `200` с `{"status":"degraded","unavailable":["redis"]}`, а запросы идут в PostgreSQL. После неудачного удаления или перезаписи процесс API пропускает устаревшие ключи до успешной инвалидации или истечения TTL.

```bash
docker compose stop redis
curl -i http://localhost:8000/health/ready
curl -i -X POST 'http://localhost:8000/simple_predict?item_id=2'
docker compose start redis
curl -i http://localhost:8000/health/ready
```

Для проверки таймаута перезапустите API с `MODEL_DELAY_MIN_S=1 MODEL_DELAY_MAX_S=1 MODEL_TIMEOUT_S=0.1` и запросите новое объявление. Ответ будет `503` с предложением использовать `/async_predict`. Если все места у модели заняты дольше `MODEL_QUEUE_TIMEOUT_S`, сервис возвращает `503` с `Retry-After: 1` и увеличивает `model_rejected_total`. Попадания в кэш не занимают семафор.

На [странице Targets](http://localhost:9090/targets) должны быть доступны [API](http://localhost:8000/metrics), [relay](http://localhost:8002/metrics) и [воркер](http://localhost:8001/metrics). Prometheus опрашивает их каждые 5 секунд. В [Grafana](http://localhost:3000/d/moderation/moderation) автоматически загружается [дашборд](observability/grafana/provisioning/dashboards/json/moderation.json) с 18 панелями. Верхние панели показывают доступность, длительность запросов и ошибки. По нижним можно отличить остановку relay от отставания воркера. В первом случае растёт возраст неопубликованных событий, во втором растёт время от создания задачи до записи результата.

Цели, расчёты SLI и бюджета ошибок вынесены в [SLO.md](SLO.md). Алерт [SimplePredictErrorBudgetBurn](observability/prometheus/alerts.yml) переходит в `Firing`, когда доля 5xx превышает 7,2% в обоих окнах 1 час и 5 минут непрерывно в течение минуты. Для воспроизведения на отдельном стенде запустите API с `MODEL_FAILURE_RATE=1`, создайте новую выборку через `python -m scripts.seed` и запустите k6 с `RATE=30` и `DURATION=2m`. При наличии предыдущего трафика учитывайте его в обоих окнах. Проверьте [Alerts](http://localhost:9090/alerts), затем верните вероятность ошибки к нулю.

![Prometheus зафиксировал превышение бюджета ошибок](docs/alert.png)

## Нагрузочное тестирование

Проверила `POST /simple_predict` в k6 0.54.0 с открытой моделью `constant-arrival-rate`. [Сценарий](load/k6.js) по умолчанию выбирает случайный ID. Для сравнения использовала `SEQUENTIAL=1`, чтобы на холодном прогоне каждое объявление попадалось только один раз. Новая выборка исключает и кэш Redis, и готовые решения в PostgreSQL. Удалять чужие ключи Redis не нужно.

На стенде работал один процесс API, задержка модели от 50 до 300 мс, вероятность ошибки 0, лимит 16, ожидание семафора 50 мс. Перезапустите API с параметрами эксперимента.

```bash
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 MODEL_MAX_CONCURRENCY=16 \
  python -m uvicorn main:app --host 0.0.0.0 --port 8000 --no-access-log
```

В другом терминале из `final project` выполните команды ниже. У k6 код выхода 99 означает нарушение порогов. Это ожидается при перегрузке.

```bash
run_load() {
  docker compose run --rm k6 run -e SEQUENTIAL=1 -e RATE="$1" -e DURATION="${2:-30s}" /scripts/k6.js
}

python -m scripts.seed --count 2000
run_load 60
python -c 'import json, pathlib; p=pathlib.Path("load/items.json"); p.write_text(json.dumps(json.loads(p.read_text())[:1500]))'
run_load 60
run_load 90
run_load 160

python -m scripts.seed --count 3000
run_load 75
python -m scripts.seed --count 3000
run_load 85
python -m scripts.seed --count 5000
run_load 90
python -m scripts.seed --count 5000
run_load 160
python -m scripts.seed --count 200
run_load 20 8s
```

Чтобы сравнить поведение без семафора, перезапустите тот же процесс с `MODEL_MAX_CONCURRENCY=0` и повторите последние четыре команды с новыми ID. После эксперимента верните лимит 16.

### Результаты

Длительность основных прогонов 30 секунд. Перцентили рассчитаны только по успешным ответам `200`. Все ошибки в таблице имеют статус `503`. В каждом прогоне `dropped_iterations=0`. Приложены [сводка](docs/load/runs.jsonl) и [исходные отчёты k6](docs/load/).

| Кэш | RPS | Лимит | Запросы | Ошибки | p95, мс | p99, мс |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Холодный | 60 | 16 | 1 801 | 0 | 289,69 | 301,83 |
| Холодный | 75 | 16 | 2 251 | 0 | 291,82 | 300,81 |
| Холодный | 85 | 16 | 2 551 | 10 (0,39%) | 295,19 | 309,82 |
| Холодный | 90 | 16 | 2 701 | 47 (1,74%) | 306,52 | 326,24 |
| Холодный | 160 | 16 | 4 800 | 2 037 (42,44%) | 332,83 | 344,66 |
| Холодный | 160 | выключен | 4 801 | 0 | 289,32 | 299,30 |
| Тёплый | 60 | 16 | 1 800 | 0 | 1,75 | 2,04 |
| Тёплый | 90 | 16 | 2 701 | 0 | 1,43 | 1,72 |
| Тёплый | 160 | 16 | 4 800 | 0 | 1,01 | 1,33 |

**Предел на холодном кэше с лимитом лежит между 85 и 90 RPS** по целям 99,5% доступности и 99% ответов за 350 мс. В среднем один вызов занимает 175 мс. У 16 мест расчётная пропускная способность около `16 / 0,175 ≈ 91` вызова в секунду. Из-за случайного разброса задержек очередь иногда ждёт дольше 50 мс ещё до этого предела. Тёплый кэш выдержал все проверенные уровни вплоть до 160 RPS.

При 160 RPS без лимита ошибок не было и p99 успешных ответов оказался ниже. Модель имитирует работу через `asyncio.sleep` и не расходует вычислительные ресурсы реальной ML-модели. Здесь семафор ограничивает число параллельных вызовов ценой отказов и дополнительного ожидания. Ускорения от него в этом эксперименте я не увидела.

| После 160 RPS | До последнего ответа | Следующие 8 секунд при 20 RPS | p99, мс |
| --- | ---: | ---: | ---: |
| Лимит 16 | 305 мс | 161 из 161 без ошибок | 302,05 |
| Без лимита | 253 мс | 160 из 160 без ошибок | 298,90 |

Время до последнего ответа измеряла от старта последнего запроса перегрузочного прогона. По точкам `http_req_duration` из `k6 run --out json=...` оно равно `max(конец) − max(конец − длительность)`. Оба режима вернулись к обычной задержке уже в первом контрольном прогоне. Долгой очереди после пика не осталось.

![Холодный прогон и переход к тёплому кэшу](docs/load.png)

![Графики для холодных прогонов с семафором и без него](docs/bulkhead.png)

Скриншоты, видео и численные результаты получены локально на macOS с PostgreSQL 16, Redis 7.4, Apache Kafka 3.9, Prometheus 2.54.1 и Grafana 11.1.4 на отдельных портах. В Compose используется Redpanda. Конфигурацию Compose проверила командой `docker compose --profile load config -q`. На машине для замеров Docker Engine не был установлен.

## Тесты

В чистом окружении прошли 171 юнит-тест и 55 интеграционных тестов. При повторном запуске все 55 интеграционных тестов снова прошли.

```bash
pytest -m "not integration"
docker compose up -d --wait postgres redis
pytest -m integration
```

Юнит-тесты работают без внешних сервисов. Интеграционные тесты создают отдельную временную базу, дважды применяют миграции и изолируют ключи Redis уникальными префиксами. Для других адресов задайте `TEST_DATABASE_URL` и `TEST_REDIS_URL`. У тестового пользователя PostgreSQL должно быть право создавать базы. В pytest Kafka producer и consumer заменены моками.

Для проверки правил Prometheus выполните `docker compose exec -T prometheus promtool test rules /etc/prometheus/alerts.test.yml`. После работы остановите локальные процессы через Ctrl+C и выполните `docker compose down`. Тома с данными сохранятся.

## Что вошло из домашних заданий

| ДЗ | Что использовала |
| --- | --- |
| 1 | Схемы запроса, строгое булево решение, правило модерации, валидация и обработка ошибок |
| 2 | Параллельные проверки через `asyncio.gather`, таймауты, семафор и [LRU на OrderedDict](workers/recent.py) для недавно обработанных сообщений |
| 3 | Миграции, репозитории пользователей и объявлений, запрос с `JOIN` для `/simple_predict` |
| 4 | Outbox, relay, Kafka-воркер, повторы, DLQ, аудит и мониторинг очереди |
| 5 | Redis с TTL, закрытие объявления, инвалидация и прямые тесты репозитория после ревью |
| 6 | Метрики, деградация при сбоях, SLO, алерт, Grafana, k6, ограничение вызовов модели и сквозной `trace_id` |

Для ожидания текущей задачи при остановке воркера использовала `TaskGroup` и `await`. Учебный мини-планировщик из ДЗ 2 остался в своей папке, сервис работает на event loop asyncio.

Код проекта самодостаточен. В `routers/` описан HTTP-контракт, в `services/` находятся модель, проверки готовности и аудит. Репозитории в `repositories/` собирают данные и управляют кэшированием. SQL и операции Redis вынесены в `storage/`, подключение внешних сервисов в `clients/`. Процессы из `jobs/` и `workers/` запускаются отдельно от API.
