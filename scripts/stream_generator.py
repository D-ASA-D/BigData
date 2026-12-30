import argparse
import csv
import json
import math
import subprocess
import time
from itertools import islice
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_DIR / "data"

FILES = (
    "EURUSD_15min.csv",
    "GBPUSD_15min.csv",
    "EURGBP_15min.csv",
    "USDJPY_15min.csv",
    "XAUUSD_15min.csv",
)


def read_events(path):
    symbol, timeframe = path.stem.split("_")

    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            yield {
                "timestamp": row["timestamp"],
                "symbol": symbol,
                "timeframe": timeframe,
                "open": row["open"],
                "high": row["high"],
                "low": row["low"],
                "close": row["close"],
                "volume": row["volume"],
            }


def generate_messages():
    number = 0

    for filename in FILES:
        for event in read_events(DATA_DIR / filename):
            number += 1

            if number % 25 == 0:
                yield json.dumps(event)[:-1]
                continue

            if number % 10 == 0:
                event["volume"] = "-1"

            yield json.dumps(event)


def send_to_kafka(messages, delay=0.5):
    cmd = [
        "sudo", "-n", "docker", "compose", "--env-file", ".env",
        "-f", "docker-compose-clickhouse-airflow-kafka-final.yaml",
        "exec", "-T", "kafka",
        "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:9092",
        "--topic", "forex_stream",
        "--producer-property",
        "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
        # Отправляем по одной записи в пакете из-за перекоса при смене пакетов (KAFKA-9965).
        "--producer-property", "batch.size=0",
    ]

    # Консольный продюсер читает по одному сообщению из каждой строки.
    with subprocess.Popen(
        cmd, cwd=PROJECT_DIR, stdin=subprocess.PIPE, text=True
    ) as proc:
        for message in messages:
            proc.stdin.write(message + "\n")
            if delay > 0:
                proc.stdin.flush()
                time.sleep(delay)

    if proc.returncode != 0:
        raise subprocess.CalledProcessError(proc.returncode, cmd)


def main():
    parser = argparse.ArgumentParser(description="Генератор событий Forex из CSV для Kafka")

    selection = parser.add_mutually_exclusive_group()
    selection.add_argument(
        "--limit", type=int, default=100, help="Число сообщений (по умолчанию 100)"
    )
    selection.add_argument(
        "--all", action="store_true", help="Прочитать все оставшиеся строки после --skip"
    )
    parser.add_argument(
        "--skip", type=int, default=0, help="Сколько исходных строк пропустить"
    )
    parser.add_argument(
        "--delay", type=float, default=0.5,
        help="Пауза при отправке в Kafka в секундах (по умолчанию 0.5, без паузы 0)"
    )
    parser.add_argument(
        "--send", action="store_true", help="Отправить сообщения в Kafka"
    )

    args = parser.parse_args()

    if args.limit < 1:
        parser.error("--limit должен быть положительным числом")
    if args.skip < 0:
        parser.error("--skip не может быть отрицательным")
    if not math.isfinite(args.delay) or args.delay < 0:
        parser.error("--delay должен быть конечным неотрицательным числом")

    # Сохраняем сквозную нумерацию для каждой 10-й и 25-й строки.
    stop = None if args.all else args.skip + args.limit
    messages = islice(generate_messages(), args.skip, stop)

    if args.send:
        send_to_kafka(messages, args.delay)
    else:
        for message in messages:
            print(message)


if __name__ == "__main__":
    main()
