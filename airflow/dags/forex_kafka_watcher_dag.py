from datetime import datetime

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor

KAFKA_CONN_ID = "kafka_default"
TOPIC = "forex_stream"


with DAG(
    dag_id="forex_kafka_watcher_dag",
    start_date=datetime(2026, 10, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["forex", "kafka", "lab8"],
) as dag:
    # В провайдере Kafka 3.2.0 сенсор вызывает defer() без отдельного флага.
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function="forex_kafka_callbacks.check_kafka_message",
        commit_offset=False,
        poll_timeout=1,
        poll_interval=5,
    )

    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function="forex_kafka_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=100_000,
        max_batch_size=100,
        poll_timeout=10,
    )

    trigger_incremental_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="forex_incremental_etl_dag",
        wait_for_completion=True,
        deferrable=True,
        poke_interval=10,
    )

    wait_for_kafka_stream >> consume_microbatch >> trigger_incremental_etl_dag
