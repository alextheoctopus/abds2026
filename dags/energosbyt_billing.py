from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
from airflow.exceptions import AirflowException

from airflow.sdk import Connection, dag, get_current_context, task


MSK = ZoneInfo("Europe/Moscow")

ORPHAN_PAYMENTS_SQL = """
    SELECT
        realty_id,
        user_id,
        price,
        invoice_deadline,
        created_at
    FROM energosbyt.fact_payments_dist
    WHERE toStartOfMonth(subtractMonths(invoice_deadline, 1)) = toDate(%(month)s)
      AND (realty_id, invoice_deadline) GLOBAL NOT IN
      (
          SELECT
              realty_id,
              deadline
          FROM energosbyt.fact_invoice_dist
          WHERE toStartOfMonth(subtractMonths(deadline, 1)) = toDate(%(month)s)
      )
"""

def get_clickhouse_client():
    import clickhouse_connect

    conn = Connection.get("energosbyt_ch")

    return clickhouse_connect.get_client(
        host=conn.host,
        port=conn.port,
        username=conn.login,
        password=conn.password or "",
        database=conn.schema,
    )


@task
def refresh_billing_month() -> str:
    #определение расчётного месяца
    start = get_current_context()["data_interval_start"]

    if start is None:
        raise ValueError("У запуска нет data_interval_start")

    month = start.astimezone(MSK).date().replace(day=1)
    #формируем идентификатор партиции
    partition = int(month.strftime("%Y%m"))

    sql_path = Path(__file__).with_name("billing.sql")
    select_sql = sql_path.read_text(encoding="utf-8-sig")

    if "%(month)s" not in select_sql:
        raise ValueError("В billing.sql отсутствует параметр месяца")

    print(f"Месяц {month}, партиция {partition}")


    client = get_clickhouse_client()
    #удаление партиции

    try:
        client.command(
            "ALTER TABLE energosbyt.mart_billing ON CLUSTER energosbyt "
            "DROP PARTITION %(partition)s",
            parameters={"partition": partition},
            settings={"alter_sync": 2},
        )
    #вставка данных
        client.command(
            "INSERT INTO energosbyt.mart_billing_dist "
            "(billing_month, realty_id, address, charged, paid, debt)\n"
            + select_sql,
            parameters={"month": month.isoformat()},
            settings={
                "distributed_foreground_insert": 1,
                "insert_quorum": 2,
            },
        )

    finally:
        client.close()

    return month.isoformat()

@task(multiple_outputs=False)
def validate_billing(month: str) -> dict:
    client = get_clickhouse_client()

    params = {"month": month}

    try:
        # 1. Получаем контрольные показатели из таблицы счетов
        invoices, expected_charged = client.query(
            """
            SELECT
                count(),
                sum(price)
            FROM energosbyt.fact_invoice_dist
            WHERE toStartOfMonth(subtractMonths(deadline, 1)) = toDate(%(month)s)
            """,
            parameters=params,
        ).first_row

        # 2. Получаем показатели рассчитанной витрины
        rows, objects, charged, paid = client.query(
            """
            SELECT
                count(),
                uniqExact(realty_id),
                sum(charged),
                sum(paid)
            FROM energosbyt.mart_billing_dist
            WHERE billing_month = toDate(%(month)s)
            """,
            parameters=params,
        ).first_row

        # 3. Проверяем корректность расчёта
        if rows != invoices or objects != rows or charged != expected_charged:
            raise AirflowException(
                f"Ошибка витрины за {month}. "
                f"Счетов {invoices}, строк {rows}, объектов {objects}. "
                f"Начислено по счетам {expected_charged}, "
                f"в витрине {charged}."
            )

        # 4. Подсчитываем платежи-сироты
        orphans = client.query(
            f"SELECT count() FROM ({ORPHAN_PAYMENTS_SQL})",
            parameters=params,
        ).first_row[0]

        # 5. Формируем результат проверки
        result = {
            "month": month,
            "charged": charged,
            "paid": paid,
            "orphans": orphans,
        }

        print(result)

        return result

    finally:
        client.close()

@task.branch
def pick_path(result: dict) -> str:
    if result["orphans"] > 0:
        return "quarantine"

    return "publish"

@task(multiple_outputs=False)
def publish() -> dict:
    ti = get_current_context()["ti"]

    result = ti.xcom_pull(task_ids="validate_billing")

    print(f"Витрина за {result['month']} опубликована")

    return result

@task(multiple_outputs=False)
def quarantine() -> dict:
    ti = get_current_context()["ti"]

    result = ti.xcom_pull(task_ids="validate_billing")

    client = get_clickhouse_client()

    try:
        client.command(
            f"""
            INSERT INTO energosbyt.bad_payments_dist
            (
                realty_id,
                user_id,
                price,
                invoice_deadline,
                created_at,
                quarantined_at
            )
            SELECT
                realty_id,
                user_id,
                price,
                invoice_deadline,
                created_at,
                now()
            FROM ({ORPHAN_PAYMENTS_SQL}) AS p
            WHERE (realty_id, user_id, price, invoice_deadline, created_at)
                GLOBAL NOT IN
                (
                    SELECT
                        realty_id,
                        user_id,
                        price,
                        invoice_deadline,
                        created_at
                    FROM energosbyt.bad_payments_dist
                    WHERE toStartOfMonth(
                        subtractMonths(invoice_deadline, 1)
                    ) = toDate(%(month)s)
                )
            """,
            parameters={"month": result["month"]},
            settings={
                "distributed_foreground_insert": 1,
                "insert_quorum": 2,
            },
        )

    finally:
        client.close()

    print(
        f"Обнаружено платежей-сирот за "
        f"{result['month']}: {result['orphans']}"
    )

    return result

@task(trigger_rule="none_failed_min_one_success")
def summary():
    ti = get_current_context()["ti"]

    # Получаем актуальный результат проверки
    checked = ti.xcom_pull(task_ids="validate_billing")

    if checked is None:
        raise AirflowException("Нет результата validate_billing")

    # Определяем выбранную ветку
    if checked["orphans"] > 0:
        path = "quarantine"
    else:
        path = "publish"

    # Получаем результат выбранной ветки
    result = ti.xcom_pull(task_ids=path)

    if result is None:
        raise AirflowException(
            f"Нет результата задачи {path}"
        )

    # Проверяем актуальность полученных данных
    if result != checked:
        raise AirflowException(
            f"Результат {path} не совпадает с validate_billing"
        )

    # Формируем итоговую сводку
    print(f"Месяц: {result['month']}")
    print(f"Ветка: {path}")
    print(f"Начислено: {result['charged']} коп.")
    print(f"Оплачено: {result['paid']} коп.")
    print(f"Платежей-сирот: {result['orphans']}")


@dag(
    dag_id="energosbyt_billing",
    schedule="0 3 11 * *",
    start_date=datetime(2023, 11, 1, tzinfo=MSK),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
    },
)


def energosbyt_billing():
    month = refresh_billing_month()

    result = validate_billing(month)

    branch = pick_path(result)

    branch >> [quarantine(), publish()] >> summary()


billing_dag = energosbyt_billing()