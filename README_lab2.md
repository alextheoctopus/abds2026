# Лабораторная работа №2. ЭнергоСбыт — кластер ClickHouse и потоковая обработка

## Цель работы

Развить хранилище ЖКХ-компании «ЭнергоСбыт», созданное в лабораторной работе №1: развернуть кластер ClickHouse с репликацией и шардированием, перенести существующую схему «звезда» и HTTP API, организовать приём показаний и платежей через Kafka, а также подготовить мониторинг в Prometheus и Grafana.

В лабораторной №1 использовался одиночный ClickHouse, CSV-загрузка показаний, SCD 1/2/3 и HTTP-сервис. В лабораторной №2 справочники, привязки и счета загружаются из CSV, **показания и платежи поступают только через Kafka**.

## Технологии и архитектура

- **ClickHouse 26.7** — 3 шарда по 2 реплики, локальные реплицируемые таблицы и `Distributed`-обёртки.
- **ClickHouse Keeper 26.7** — 3 узла для метаданных репликации и координации DDL.
- **Kafka 7.6.1 (KRaft)** — потоки показаний и платежей, по одному топику на шард для каждого потока.
- **Python** — генератор CSV, загрузчик, Kafka-продюсер и утилиты управления.
- **FastAPI** — HTTP-доступ к данным через `*_dist`.
- **Prometheus и Grafana** — технические и бизнес-метрики.
- **Docker Compose / Makefile** — развёртывание проекта.

### Топология кластера

| Шард | Первая реплика | Вторая реплика |
|---|---|---|
| 1 | `energosbyt_ch1` | `energosbyt_ch2` |
| 2 | `energosbyt_ch3` | `energosbyt_ch4` |
| 3 | `energosbyt_ch5` | `energosbyt_ch6` |

Кластер называется `energosbyt`; в `remote-servers.xml` для каждого шарда задано `internal_replication=true`. Макросы `{shard}` и `{replica}` индивидуальны для каждого узла. Три Keeper работают как отдельный кворум. Конфигурация ClickHouse использует порт `9363` для метрик; Keeper — `9369`.

Для всех факт-таблиц ключ шардирования одинаковый:

```sql
(realty_id - 1) % 3
```

Это важно для корректировок показаний и аннулирования привязок: все версии данных одного объекта недвижимости должны попадать на один шард. Для небольших измерений `dim_*` выбран ключ `id`: версии одной сущности направляются на один шард, что удобно при чтении исторических версий. `Distributed` направляет запись на один из шардов, а репликация внутри шарда выполняется движком `Replicated*`.

## Схема данных

База данных — `energosbyt`. Локальные таблицы создаются через `ON CLUSTER energosbyt` по пути Keeper `/clickhouse/tables/{shard}/<имя_таблицы>`, с именем реплики `{replica}`.

| Таблица | Локальный движок | Назначение |
|---|---|---|
| `dim_realty` | `ReplicatedMergeTree` | Объекты недвижимости |
| `dim_gauges` | `ReplicatedMergeTree` | Счётчики |
| `dim_tariffs` | `ReplicatedReplacingMergeTree(updated_at)` | История тарифов, SCD 2 |
| `dim_users` | `ReplicatedReplacingMergeTree(updated_at)` | Собственники, SCD 1/3 |
| `fact_gauge_bindings` | `ReplicatedVersionedCollapsingMergeTree(sign, version)` | Установка и аннулирование счётчиков |
| `fact_meter_readings` | `ReplicatedReplacingMergeTree(created_at)` | Ежедневные показания и корректировки |
| `fact_invoice` | `ReplicatedMergeTree` | Начисления |
| `fact_payments` | `ReplicatedMergeTree` | Платежи |

У каждой локальной таблицы есть обёртка `<имя_таблицы>_dist` с движком `Distributed` — всего 16 таблиц на узле (8 локальных + 8 распределённых). Поля первой лабораторной сохранены; для платежей добавлена таблица `fact_payments` с полями `realty_id`, `user_id`, `price` (копейки), `invoice_deadline`, `created_at`.

Основные принципы физической организации: сортировка измерений по идентификаторам, сохранение версий тарифов по `(id, valid_from)`, хранение исправлений показаний с более поздним `created_at`, месячное партиционирование показаний и счетов. Значения сортировки и партиционирования задаются SQL в `sql/lab2/01_create_cluster_tables.sql`.

## Генерация и загрузка данных

`make gen` генерирует CSV в `data/` для шести таблиц:

| Таблица | Планируемое количество строк |
|---|---:|
| `dim_realty` | 1 000 |
| `dim_gauges` | 1 100 |
| `dim_tariffs` | 2 |
| `dim_users` | 1 000 |
| `fact_gauge_bindings` | 1 200 |
| `fact_invoice` | 36 000 |

`make load` загружает CSV через `*_dist` с распределением по шардам. Перед повторной загрузкой скрипт очищает локальные таблицы во всём кластере и проверяет очередь `system.distribution_queue`. Данные `fact_meter_readings` и `fact_payments` через CSV **не загружаются**.

Папки `data/` и `volume/` не должны попадать в Git.

## Kafka: маршрутизация и обработка потока

Kafka использует KRaft и один раздел на каждый топик. Шард для объекта определяется по формуле `(realty_id - 1) % 3 + 1`.

| Вид сообщений | Топики | Узлы-консьюмеры |
|---|---|---|
| Показания | `gauges_shard1`, `gauges_shard2`, `gauges_shard3` | `ch1`, `ch3`, `ch5` |
| Платежи | `payments_shard1`, `payments_shard2`, `payments_shard3` | `ch1`, `ch3`, `ch5` |

На первой реплике каждого шарда создаются две Kafka-таблицы и два материализованных представления. Они направляют сообщения `JSONEachRow` в локальные реплицируемые таблицы. Вторая реплика **не читает Kafka**, а получает данные через репликацию ClickHouse. Для шести Kafka-таблиц используются отдельные consumer groups: `clickhouse_gauges_shard1..3` и `clickhouse_payments_shard1..3`.

Продюсер в `app/streamer/` формирует показания каждого объекта за каждый день периода **2023-11-01 — 2026-10-31**, включая корректировки, и платежи по выставленным счетам. Предусмотрены полная оплата, частичная оплата несколькими платежами и неоплаченные счета. Показания и платежи отправляются пакетами, с маршрутизацией по `realty_id`.

Внутри Docker Kafka доступна по `energosbyt_kafka:29092`, с хоста — через `localhost:9092`.

## HTTP API

Сервис работает на порту `8080`. Во второй лабораторной используются следующие контракты:

| Метод | Путь | Результат |
|---|---|---|
| `GET` | `/ping` | `200 OK`, пустое тело |
| `GET` | `/realty/{id}/readings?date_from=YYYY-MM-DD&date_to=YYYY-MM-DD` | Актуальные показания по датам, с учётом корректировок через `FINAL` |
| `GET` | `/realty/{id}/payments?limit=10&offset=0` | Платежи объекта, сортировка по `created_at DESC`, пагинация и общий `count` |

Считывание данных выполняется через `dim_realty_dist`, `fact_meter_readings_dist` и `fact_payments_dist`. Некорректные параметры обрабатываются кодом `400`, отсутствие объекта — `404`. Записи показаний и платежей через API в этой лабораторной нет.

## Мониторинг

Prometheus собирает метрики шести узлов ClickHouse, трёх Keeper и Kafka Exporter. В Grafana конфигурация источников данных и дашборда хранится в репозитории и подхватывается через provisioning.

Обязательные панели дашборда:

1. Состояние кластера — доступность 6 ClickHouse и 3 Keeper.
2. Consumer lag — отставание шести групп Kafka.
3. Потребление по месяцам за 36 месяцев.
4. Распределение данных по трём шардам.
5. Собираемость по месяцам — начислено и оплачено.
6. Топ объектов по потреблению за последний месяц.

Адреса при стандартной конфигурации: FastAPI — `http://localhost:8080`, Kafka UI — `http://localhost:8081` (во избежание конфликта с API), Prometheus — `http://localhost:9090`, Grafana — `http://localhost:3000` (логин и пароль задаются в `.env.local`).

## Структура проекта

```text
abds2026/
├── app/
│   ├── api.py
│   ├── database.py
│   ├── Dockerfile
│   └── streamer/
│       ├── streamer.py
│       ├── requirements.txt
│       └── Dockerfile
├── configs/
│   ├── clickhouse/
│   │   ├── macros/
│   │   ├── remote-servers.xml
│   │   └── prometheus.xml
│   ├── keeper/
│   ├── prometheus/
│   └── grafana/
├── scripts/
│   ├── generate_data.py
│   ├── load_data.py
│   ├── run_sql.py
│   ├── wait_clickhouse.py
│   ├── create_kafka_topics.py
│   └── teardown.py
├── sql/
│   └── lab2/
│       ├── 01_create_cluster_tables.sql
│       ├── 02_create_distributed_tables.sql
│       ├── 03_create_kafka_ch1.sql
│       ├── 03_create_kafka_ch3.sql
│       └── 03_create_kafka_ch5.sql
├── docker-compose.yml
├── Makefile
├── .env.local
└── .labrc
```

## Запуск

Для проверки лабораторной в корне проекта должен быть файл `.labrc`:

```dotenv
LAB=2
```

Все обязательные параметры находятся в `.env.local`; файл коммитится в учебный репозиторий и не должен содержать личных секретов. Имена переменных соответствуют заданию: `APP_PORT`, `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_DATABASE`, `KAFKA_HOST`, `KAFKA_PORT`, `GRAFANA_HOST`, `GRAFANA_PORT`, `GRAFANA_USER`, `GRAFANA_PASSWORD`.

```bash
make run             # Запустить сервисы
make setup           # Создать схемы, топики, сгенерировать и загрузить CSV
make streamer-start  # Запустить продюсер в фоне
make streamer-stop   # Остановить продюсер
make teardown        # Удалить таблицы, топики, группы и метаданные лабораторной
make stop            # Остановить сервисы
```

Отдельные цели: `make schema`, `make kafka-schema`, `make kafka-topics`, `make gen`, `make load`.

> **Внимание:** `make teardown` удаляет данные лабораторной; не запускайте его для диагностики без необходимости. Не используйте `docker compose down -v`, если хотите сохранить данные.

## Проверки и сценарии

Ниже — команды для воспроизведения. Запускать их имеет смысл только после полной настройки Kafka и данных.

### 1. Топология кластера

```bash
docker exec energosbyt_ch1 clickhouse-client --query "SELECT cluster, shard_num, replica_num, host_name FROM system.clusters WHERE cluster = 'energosbyt' ORDER BY shard_num, replica_num"
```

Ожидается 6 строк (3 шарда × 2 реплики).

### 2. Состояние реплицируемых таблиц

```bash
docker exec energosbyt_ch1 clickhouse-client --query "SELECT hostName(), table, is_readonly, is_session_expired FROM clusterAllReplicas('energosbyt', system.replicas) WHERE database = 'energosbyt' ORDER BY hostName(), table"
```

Ожидается 48 строк, `is_readonly=0` и `is_session_expired=0`.

### 3. Счета на всех шардах

```bash
docker exec energosbyt_ch1 clickhouse-client --query "SELECT hostName(), count() FROM cluster('energosbyt', energosbyt.fact_invoice) GROUP BY hostName() ORDER BY hostName()"
```

После загрузки 36 000 счетов ожидается около 12 000 на каждом шарде. Для проверки репликации отдельно используйте `clusterAllReplicas`.

### 4. Показания из Kafka и корректировки

Контрольное сообщение для `realty_id=1` направляется в `gauges_shard1`. Проверяем, что оно появляется в `fact_meter_readings` на `ch1` и `ch2`, но отсутствует на других шардах. Затем отправляем запись с тем же ключом и более поздним `created_at` и проверяем результат через `FINAL`.

```sql
SELECT realty_id, reading_date, day_kw, night_kw, created_at
FROM energosbyt.fact_meter_readings FINAL
WHERE realty_id = 1 AND reading_date = '2026-10-01';
```

### 5. Отказ и восстановление реплики

Останавливаем только вторую реплику шарда (например, `energosbyt_ch2`), убеждаемся, что первая продолжает принимать поток, запускаем вторую и сравниваем количество строк на репликах. Этот сценарий **нельзя считать выполненным без фактического запуска**.

### 6. Платежи и собираемость

```sql
SELECT
    (SELECT sum(price) FROM energosbyt.fact_payments_dist) AS paid,
    (SELECT sum(price) FROM energosbyt.fact_invoice_dist) AS charged;
```

Ожидается `0 < paid < charged`. Для частичных платежей проверяем, что существуют пары `(realty_id, invoice_deadline)` с двумя и более платежами.

### 7. Kafka consumer lag

После `make streamer-stop` сверяем offsets групп Kafka; ожидаемый `LAG=0` после обработки оставшихся сообщений.

## Текущий статус проверок

**Подтверждено локальными командами:**

- Все шесть ClickHouse и три Keeper находились в состоянии `Up`.
- `system.clusters` вернула 3 шарда × 2 реплики.
- Запрос к `system.zookeeper` выполнился успешно.
- На каждом узле создано по 16 таблиц.
- У всех 48 локальных реплицируемых таблиц в момент проверки `is_readonly=0`, `is_session_expired=0`.
- `SELECT count()` из `fact_invoice_dist` вернул 36 000; `system.distribution_queue` была пуста.

**Ещё не подтверждено интеграционными тестами:**

- Полный `make setup` на чистом кластере и его выполнение в пределах 10 минут.
- Потоковая загрузка обоих типов сообщений, шесть Kafka consumer groups и их lag.
- Корректировка показаний из Kafka и восстановление после остановки реплики.
- HTTP-контракты на новых данных и работа шести панелей Grafana.
- Полная очистка `make teardown` и успешный повторный `make setup`.

> При одной локальной загрузке `make load` возник тайм-аут ожидания Distributed INSERT. Несмотря на это, все 36 000 счетов появились и очередь распределения была пуста. 
