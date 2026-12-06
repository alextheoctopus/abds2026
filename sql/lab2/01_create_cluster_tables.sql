-- Лабораторная №2: локальные реплицируемые таблицы.
-- Колонки, типы и ORDER BY сохранены из SQL лабораторной №1.
-- Запускать один раз на ch1 через clickhouse-client --multiquery.
CREATE DATABASE IF NOT EXISTS energosbyt ON CLUSTER energosbyt;

CREATE TABLE IF NOT EXISTS energosbyt.dim_realty ON CLUSTER energosbyt
(
    id UInt64,
    address String,
    square UInt32,
    type String,
    number String,
    rooms UInt8,
    floor UInt8,
    porch UInt8,
    created_at DateTime
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/dim_realty', '{replica}')
ORDER BY id;

CREATE TABLE IF NOT EXISTS energosbyt.dim_gauges ON CLUSTER energosbyt
(
    id UInt64,
    name String,
    country String,
    created_at DateTime
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/dim_gauges', '{replica}')
ORDER BY id;

CREATE TABLE IF NOT EXISTS energosbyt.dim_tariffs ON CLUSTER energosbyt
(
    id UInt64,
    name String,
    price_day_kwph UInt32,
    price_night_kwph UInt32,
    valid_from DateTime,
    valid_to DateTime,
    created_at DateTime,
    updated_at DateTime
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/dim_tariffs', '{replica}', updated_at)
ORDER BY (id, valid_from);

CREATE TABLE IF NOT EXISTS energosbyt.dim_users ON CLUSTER energosbyt
(
    id UInt64,
    fio String,
    phone String,
    phone_prev String,
    created_at DateTime,
    updated_at DateTime
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/dim_users', '{replica}', updated_at)
ORDER BY id;

CREATE TABLE IF NOT EXISTS energosbyt.fact_gauge_bindings ON CLUSTER energosbyt
(
    gauge_id UInt64,
    realty_id UInt64,
    created_at DateTime,
    sign Int8,
    version UInt64
)
ENGINE = ReplicatedVersionedCollapsingMergeTree('/clickhouse/tables/{shard}/fact_gauge_bindings', '{replica}', sign, version)
ORDER BY (gauge_id, realty_id);

CREATE TABLE IF NOT EXISTS energosbyt.fact_meter_readings ON CLUSTER energosbyt
(
    realty_id UInt64,
    user_id UInt64,
    tariff_id UInt64,
    gauge_id UInt64,
    reading_date Date,
    day_kw UInt32,
    night_kw UInt32,
    created_at DateTime
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/fact_meter_readings', '{replica}', created_at)
PARTITION BY toYYYYMM(reading_date)
ORDER BY (realty_id, gauge_id, reading_date);

CREATE TABLE IF NOT EXISTS energosbyt.fact_invoice ON CLUSTER energosbyt
(
    realty_id UInt64,
    user_id UInt64,
    tariff_id UInt64,
    gauge_id UInt64,
    day_kw UInt32,
    night_kw UInt32,
    price UInt64,
    deadline Date,
    created_at DateTime
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/fact_invoice', '{replica}')
PARTITION BY toYYYYMM(created_at)
ORDER BY (realty_id, deadline, gauge_id, created_at);

CREATE TABLE IF NOT EXISTS energosbyt.fact_payments ON CLUSTER energosbyt
(
    realty_id UInt64,
    user_id UInt64,
    price UInt64,
    invoice_deadline Date,
    created_at DateTime
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/fact_payments', '{replica}')
PARTITION BY toYYYYMM(created_at)
ORDER BY (realty_id, invoice_deadline, created_at);
