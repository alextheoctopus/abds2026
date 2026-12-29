FROM apache/airflow:3.1.0

USER airflow
#уст. python-библиотеку для взаимодействия с ClickHouse.
RUN pip install --no-cache-dir \
    "apache-airflow==3.1.0" \
    "clickhouse-connect==0.8.18"

COPY --chown=airflow:root start.sh /opt/airflow/start.sh
# копируем внутрь образа наш скрипт запуска
RUN sed -i 's/\r$//' /opt/airflow/start.sh
#чтобы линукс не ругался
CMD ["bash", "/opt/airflow/start.sh"]