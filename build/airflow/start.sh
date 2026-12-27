#!/usr/bin/env bash
#обработка ошибок
set -euo pipefail
#настройки авторизации
cp /opt/airflow/configs/passwords.json /opt/airflow/passwords.json

export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/opt/airflow/passwords.json
#иниц. базы метаданных (инф. о даге)
airflow db migrate
#импорт подключения к ClickHouse
# --overwrite позволяет обновлять существующее подключение при повторном запуске контейнера
airflow connections import --overwrite /opt/airflow/configs/connections.json
#запуск компонентов Airflow
airflow api-server --host 0.0.0.0 --port 8080 &

airflow dag-processor &

airflow scheduler &
#ожидание завершения процессов
wait -n