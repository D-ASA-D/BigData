import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.models import Variable
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


CLICKHOUSE_CONN_ID = "click_test"
WATERMARK = "forex_etl_watermark_ms"
START_MS = "{{ var.value.get('" + WATERMARK + "', '0') | int }}"


def on_failure_alert(context):
    ti = context["task_instance"]

    logging.error(
        f"[ALERT] Задача '{ti.task_id}' в DAG '{ti.dag_id}' "
        f"завершилась с ошибкой (run_id={context['run_id']})."
    )


def read_batch(ti):

    result = ti.xcom_pull(
        task_ids="load_group.get_max_raw_inserted_at"
    )

    if not result:
        raise ValueError("Не получены границы загрузки из XCom.")

    if isinstance(result[0], (list, tuple)):
        result = result[0]

    return tuple(int(value) for value in result)


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}


with DAG(
    dag_id="forex_incremental_etl_dag",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "forex", "lab8"],
) as dag:

    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql=f"""
            SELECT count()
            FROM staging.forex_raw
            WHERE record_inserted_at >
                fromUnixTimestamp64Milli({START_MS}, 'Europe/Moscow')
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60,
        soft_fail=True,
    )

    @task_group(group_id="load_group")
    def load_group():

        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql=f"""
                WITH
                    fromUnixTimestamp64Milli(
                        {START_MS}, 'Europe/Moscow'
                    ) AS start_at,

                    (
                        SELECT max(record_inserted_at)
                        FROM staging.forex_raw
                        WHERE record_inserted_at > start_at
                    ) AS end_at

                SELECT
                    toUnixTimestamp64Milli(end_at) AS end_ms,
                    toUnixTimestamp64Milli(start_at) AS start_ms,
                    count() AS raw_rows,

                    (
                        SELECT count()
                        FROM storage.forex_clean
                        WHERE raw_record_inserted_at > start_at
                          AND raw_record_inserted_at <= end_at
                    ) AS clean_before,

                    (
                        SELECT count()
                        FROM staging.forex_errors
                        WHERE raw_record_inserted_at > start_at
                          AND raw_record_inserted_at <= end_at
                    ) AS errors_before

                FROM staging.forex_raw
                WHERE record_inserted_at > start_at
                  AND record_inserted_at <= end_at
            """,
            do_xcom_push=True,
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:

            hook = ClickHouseHook(
                clickhouse_conn_id=CLICKHOUSE_CONN_ID
            )

            ti = kwargs["ti"]

            end_ms, start_ms, _, clean_before, _ = read_batch(ti)

            start = f"fromUnixTimestamp64Milli({start_ms}, 'Europe/Moscow')"
            end = f"fromUnixTimestamp64Milli({end_ms}, 'Europe/Moscow')"

            interval = f"""
                raw_record_inserted_at > {start}
                AND raw_record_inserted_at <= {end}
            """

            insert_sql = f"""
                INSERT INTO storage.forex_clean
                (
                    event_time,
                    symbol,
                    timeframe,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    raw_record_inserted_at
                )
                SELECT
                    event_time,
                    symbol,
                    timeframe,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    raw_record_inserted_at

                FROM staging.forex_valid_view(
                    inserted_at_start = {start},
                    inserted_at_end = {end}
                )

                WHERE (
                    symbol,
                    timeframe,
                    event_time,
                    raw_record_inserted_at
                ) NOT IN
                (
                    SELECT
                        symbol,
                        timeframe,
                        event_time,
                        raw_record_inserted_at
                    FROM storage.forex_clean
                    WHERE {interval}
                )
            """

            hook.run(insert_sql)

            rows_after = hook.get_first(f"""
                SELECT count()
                FROM storage.forex_clean
                WHERE {interval}
            """)[0]

            inserted_rows = int(rows_after) - clean_before

            logging.info(
                f"Вставлено валидных записей: {inserted_rows}"
            )

            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:

            hook = ClickHouseHook(
                clickhouse_conn_id=CLICKHOUSE_CONN_ID
            )

            ti = kwargs["ti"]

            end_ms, start_ms, _, _, errors_before = read_batch(ti)

            start = f"fromUnixTimestamp64Milli({start_ms}, 'Europe/Moscow')"
            end = f"fromUnixTimestamp64Milli({end_ms}, 'Europe/Moscow')"

            interval = f"""
                raw_record_inserted_at > {start}
                AND raw_record_inserted_at <= {end}
            """

            insert_sql = f"""
                INSERT INTO staging.forex_errors
                (
                    timestamp,
                    symbol,
                    timeframe,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    _message_timestamp,
                    _topic,
                    _partition,
                    _offset,
                    _error,
                    _raw_message,
                    raw_record_inserted_at,
                    error_reason
                )
                SELECT
                    timestamp,
                    symbol,
                    timeframe,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    _message_timestamp,
                    _topic,
                    _partition,
                    _offset,
                    _error,
                    _raw_message,
                    raw_record_inserted_at,
                    error_reason

                FROM staging.forex_errors_view(
                    inserted_at_start = {start},
                    inserted_at_end = {end}
                )

                WHERE (_topic, _partition, _offset) NOT IN
                (
                    SELECT
                        _topic,
                        _partition,
                        _offset
                    FROM staging.forex_errors
                    WHERE {interval}
                )
            """

            hook.run(insert_sql)

            rows_after = hook.get_first(f"""
                SELECT count()
                FROM staging.forex_errors
                WHERE {interval}
            """)[0]

            inserted_errors = int(rows_after) - errors_before

            logging.info(
                f"Вставлено ошибочных записей: {inserted_errors}"
            )

            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()

        get_max_raw_inserted_at >> valid
        get_max_raw_inserted_at >> errors

        return {
            "valid": valid,
            "errors": errors,
            "max_raw_inserted_at": get_max_raw_inserted_at,
        }

    @task(task_id="check_results", multiple_outputs=False)
    def check_results(
        inserted_rows: int,
        inserted_errors: int,
        **kwargs
    ) -> dict:

        ti = kwargs["ti"]

        end_ms, start_ms, raw_rows, clean_before, errors_before = read_batch(ti)

        if end_ms <= start_ms or inserted_rows < 0 or inserted_errors < 0:
            raise ValueError("Некорректный интервал или счётчик вставки.")

        total_rows = (
            clean_before
            + errors_before
            + inserted_rows
            + inserted_errors
        )

        logging.info(
            f"Интервал ({start_ms}, {end_ms}] мс, "
            f"raw={raw_rows}, clean + errors={total_rows}"
        )

        if total_rows != raw_rows:
            raise ValueError(
                f"Нарушен баланс строк. "
                f"В raw {raw_rows}, загружено {total_rows}."
            )

        Variable.set(WATERMARK, str(end_ms))

        summary = {
            "inserted_rows": inserted_rows,
            "inserted_errors": inserted_errors,
        }

        return summary

    @task(task_id="notify")
    def notify(summary: dict):
        logging.info(f"Итог загрузки котировок — {summary}")

    load_result = load_group()

    wait_for_new_raw_data >> load_result["max_raw_inserted_at"]

    check_task = check_results(
        load_result["valid"],
        load_result["errors"]
    )

    notify(check_task)