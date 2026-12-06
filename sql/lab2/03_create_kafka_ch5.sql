-- Создавать ТОЛЬКО на energosbyt_ch5; без ON CLUSTER.
-- Kafka consumer работает на первой реплике шарда 3.
CREATE TABLE IF NOT EXISTS energosbyt.kafka_gauge_readings_shard3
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
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'energosbyt_kafka:29092',
    kafka_topic_list = 'gauges_shard3',
    kafka_group_name = 'clickhouse_gauges_shard3',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS energosbyt.mv_kafka_to_meter_readings_shard3
TO energosbyt.fact_meter_readings
AS SELECT
    realty_id, user_id, tariff_id, gauge_id, reading_date,
    day_kw, night_kw, created_at
FROM energosbyt.kafka_gauge_readings_shard3;

CREATE TABLE IF NOT EXISTS energosbyt.kafka_payments_shard3
(
    realty_id UInt64,
    user_id UInt64,
    price UInt64,
    invoice_deadline Date,
    created_at DateTime
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'energosbyt_kafka:29092',
    kafka_topic_list = 'payments_shard3',
    kafka_group_name = 'clickhouse_payments_shard3',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS energosbyt.mv_kafka_to_payments_shard3
TO energosbyt.fact_payments
AS SELECT
    realty_id, user_id, price, invoice_deadline, created_at
FROM energosbyt.kafka_payments_shard3;
