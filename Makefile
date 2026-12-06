.RECIPEPREFIX := >
.DEFAULT_GOAL := run

COMPOSE = docker compose --env-file .env.local
include .env.local

.PHONY: build run stop services check-running schema gen load setup kafka-schema kafka-topics streamer-start streamer-stop teardown

build:
>$(COMPOSE) build

run:
>$(COMPOSE) up -d

stop:
>$(COMPOSE) down

services:
>$(COMPOSE) ps -a

check-running:
>python scripts/wait_clickhouse.py

schema: check-running
>python scripts/run_sql.py sql/lab2/01_create_cluster_tables.sql
>python scripts/run_sql.py sql/lab2/02_create_distributed_tables.sql

gen:
>python scripts/generate_data.py

load: check-running
>python scripts/load_data.py

kafka-topics:
>python scripts/create_kafka_topics.py

kafka-schema: check-running kafka-topics
>python scripts/run_sql.py sql/lab2/03_create_kafka_ch1.sql --service energosbyt_ch1
>python scripts/run_sql.py sql/lab2/03_create_kafka_ch3.sql --service energosbyt_ch3
>python scripts/run_sql.py sql/lab2/03_create_kafka_ch5.sql --service energosbyt_ch5

setup: check-running
>$(MAKE) schema
>$(MAKE) gen
>$(MAKE) load
>$(MAKE) kafka-schema

# Destructive: removes lab tables, Kafka topics/groups and lab Keeper metadata.
teardown: check-running
>python scripts/teardown.py

streamer-start:
>$(COMPOSE) up -d --no-deps --build energosbyt_streamer

streamer-stop:
>$(COMPOSE) --profile streaming stop energosbyt_streamer
