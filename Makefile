.RECIPEPREFIX := >
.DEFAULT_GOAL := run
.NOTPARALLEL:

include .env.local

COMPOSE := docker compose --env-file .env.local

# Настройки для Windows и Linux
ifeq ($(OS),Windows_NT)
PYTHON ?= py -3
AIRFLOW_UID ?= 50000
else
PYTHON ?= python3
AIRFLOW_UID ?= $(shell id -u)
endif

export AIRFLOW_UID

.PHONY: build run stop services check-running schema gen load setup teardown
.PHONY: kafka-topics kafka-schema streamer-start streamer-stop
.PHONY: airflow-wait

# Сборка Docker-образов
build:
>$(COMPOSE) build

# Запуск инфраструктуры
run:
>$(PYTHON) -c "from pathlib import Path; Path('volume/airflow_logs').mkdir(parents=True, exist_ok=True)"
>$(COMPOSE) up -d --build $(SERVICES)

# Остановка инфраструктуры
stop:
>$(COMPOSE) down

# Состояние контейнеров
services:
>$(COMPOSE) ps -a

# Ожидание готовности Airflow
airflow-wait:
>$(COMPOSE) up -d --no-recreate --wait --wait-timeout 180 energosbyt_airflow

# Проверка готовности ClickHouse
check-running:
>$(PYTHON) scripts/wait_clickhouse.py

# Создание таблиц ClickHouse
schema: check-running
>$(PYTHON) scripts/run_sql.py sql/lab2/01_create_cluster_tables.sql
>$(PYTHON) scripts/run_sql.py sql/lab2/02_create_distributed_tables.sql
>$(PYTHON) scripts/run_sql.py sql/lab3/01_create_billing.sql

# Создание топиков Kafka
kafka-topics:
>$(PYTHON) scripts/create_kafka_topics.py

# Создание Kafka-таблиц и материализованных представлений
kafka-schema: check-running kafka-topics
>$(PYTHON) scripts/run_sql.py sql/lab2/03_create_kafka_ch1.sql --service energosbyt_ch1
>$(PYTHON) scripts/run_sql.py sql/lab2/03_create_kafka_ch3.sql --service energosbyt_ch3
>$(PYTHON) scripts/run_sql.py sql/lab2/03_create_kafka_ch5.sql --service energosbyt_ch5

# Генерация данных
gen:
>$(PYTHON) scripts/generate_data.py

# Загрузка данных
load: check-running
>$(PYTHON) scripts/load_data.py

# Полная инициализация проекта
setup: schema gen load kafka-schema

# Удаление таблиц, топиков и метаданных
teardown: check-running
>$(PYTHON) scripts/teardown.py

# Запуск генератора потоковых данных
streamer-start:
>$(COMPOSE) up -d --no-deps --build energosbyt_streamer

# Остановка генератора потоковых данных
streamer-stop:
>$(COMPOSE) --profile streaming stop energosbyt_streamer
>$(PYTHON) scripts/wait_stream.py
