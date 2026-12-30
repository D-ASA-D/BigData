# Отчет ЛР 8

**Построение сквозного событийно-управляемого конвейера данных (Event-Driven End-to-End Data Pipeline) на базе Apache Kafka, ClickHouse и Apache Airflow**

Министерство науки и высшего образования Российской Федерации\
Федеральное государственное бюджетное образовательное учреждение высшего образования\
**"Рязанский государственный радиотехнический университет имени В.Ф. Уткина"**\
Кафедра "Вычислительная и прикладная математика"

**Дисциплина** - "Основы работы с большими данными"\
**Выполнил** - студент группы 3413 Рябов В.Ю.\
**Проверил** - доц. Сергеев Ю.А.\
Рязань, 2026

## Паспорт набора данных

В [пяти CSV-файлах](https://huggingface.co/datasets/Rogendo/forex-dukas-copy/tree/3507e5e8e906213e1502d45480f60a1cb0104967/data) набора [Rogendo/forex-dukas-copy](https://huggingface.co/datasets/Rogendo/forex-dukas-copy) на Hugging Face содержится 1 999 191 свеча за период с 1 января 2008 года по 12 августа 2026 года.
Каждая свеча описывает 15 минут торгов по одной из четырех валютных пар (`EURUSD`, `GBPUSD`, `EURGBP`, `USDJPY`) или золоту (`XAUUSD`).

![Подтверждение регистрации датасета](screenshots/01-registration.png)

*Рисунок 1. Подтверждение регистрации индивидуального датасета*

**Таблица 1. Смысл полей события**

| Поле | Содержание |
| --- | --- |
| `timestamp` | Время свечи в UTC. |
| `symbol`, `timeframe` | Код инструмента и длительность интервала из имени файла. |
| `open`, `close` | Цена в начале и в конце интервала. |
| `high`, `low` | Наибольшая и наименьшая цена за интервал. |
| `volume` | Объем за интервал в единицах источника. |

## Проверка качества данных

[Скрипт загрузки](scripts/load_profile.sh) поместил все пять CSV в отдельную таблицу `default.forex_csv_profile`.
[Профилирование](sql/data_profiling.sql) не выявило ошибок преобразования цен и объемов.

![Рисунок 2. Результаты профилирования исходных CSV-файлов](screenshots/02-csv-profile.png)

*Рисунок 2. Пропусков и ошибок разбора дат нет. Внутри каждого файла временные метки уникальны*

У 95 816 свечей (4,79 %) объем равен нулю. Такие свечи допустимы, если остальные поля проходят проверку.
При нескольких нарушениях `multiIf` выбирает первую ошибку по порядку из таблицы 2.

**Таблица 2. Правила отбраковки**

| Поле | Условие отбраковки | `error_reason` | Обоснование |
|---|---|---|---|
| `_error` | `_error IS NOT NULL` | `kafka_json_parse_error` | Не удалось разобрать JSON. |
| Любое поле события | `NULL`, пустая строка или одни пробелы | `missing_required_field` | Все восемь полей нужны для определения свечи и расчета показателей. |
| `timestamp` | Время не распознано | `invalid_timestamp` | Нельзя определить час и день свечи. |
| `symbol` | Код вне списка пяти инструментов | `invalid_symbol` | Инструмент не входит в выборку. |
| `timeframe` | Интервал отличается от `15min` | `invalid_timeframe` | При смешении интервалов объем можно учесть дважды. |
| `open`, `high`, `low`, `close` | Ошибка преобразования в `Decimal(18, 6)` | `invalid_price` | Цены хранятся с точностью до шести знаков. |
| `volume` | Ошибка преобразования в `Float64`, бесконечность или `NaN` | `invalid_volume` | Для суммы и перцентиля нужны конечные значения. |
| `open`, `high`, `low`, `close` | Хотя бы одна цена не больше нуля | `non_positive_price` | Цены валют и золота положительны. |
| `high`, `low` | `high < low` | `high_less_than_low` | Максимум не может быть меньше минимума. |
| `open`, `close` | Цена вне диапазона `[low, high]` | `price_out_of_range` | Открытие и закрытие входят в диапазон цен свечи. |
| `volume` | `volume < 0` | `negative_volume` | Объем торгов не может быть отрицательным. |

## Архитектура конвейера и стенд

ClickHouse и Airflow читают `forex_stream` независимо. ClickHouse сохраняет сообщения, Airflow запускает ETL.

![Архитектура конвейера](screenshots/architecture.png)

*Рисунок 3. Архитектура конвейера. Пунктиром обозначены вызовы из Airflow*

Стенд развернут в UTM на Ubuntu 24.04.4 LTS (ARM64, 4 виртуальных процессора, 15 ГиБ памяти).

![Рисунок 4. Состояние сервисов при запуске проекта](screenshots/04-services.png)

*Рисунок 4. Восемь сервисов запущены, `airflow-init` завершился с кодом 0*

## Хранилище ClickHouse

[Скрипт инициализации](sql/init.sql) создал 11 объектов в трех базах.

- В `staging.forex_raw` данные разбиты по месяцам загрузки для отбора нужных партиций при инкрементальной обработке. Сортировка по `(record_inserted_at, _partition, _offset)` ускоряет выборку новых сообщений по времени загрузки. Срок хранения составляет 30 суток.
- В `storage.forex_clean` свечи разбиты по годам и отсортированы по `(symbol, event_time)` для выборки по инструменту и периоду. Проекция `p_daily_symbol` хранит суточные агрегаты.
- При вставке в `forex_clean` обновляются часовая и суточная витрины в `data_marts`. Обе группируют свечи по инструменту и времени в UTC.

<details>
<summary>Полный SQL-скрипт создания трех слоев</summary>

```sql
-- Создание баз данных

CREATE DATABASE IF NOT EXISTS staging;

CREATE DATABASE IF NOT EXISTS storage;

CREATE DATABASE IF NOT EXISTS data_marts;

-- Создание таблицы-очереди Kafka

CREATE TABLE IF NOT EXISTS staging.forex_queue
(
    timestamp Nullable(String),
    symbol Nullable(String),
    timeframe Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'forex_stream',
    kafka_group_name = 'clickhouse_forex_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream';

-- Создание таблицы хранения сырых данных

CREATE TABLE IF NOT EXISTS staging.forex_raw
(
    -- Бизнес-поля
    timestamp Nullable(String),
    symbol Nullable(String),
    timeframe Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String),

    -- Метаданные Kafka
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    -- Сведения об ошибках разбора JSON
    _error Nullable(String),
    _raw_message Nullable(String),

    -- Время загрузки записи в ClickHouse
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;


-- Материализованное представление для загрузки данных из Kafka

CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_forex_kafka
TO staging.forex_raw
AS
SELECT
    -- Бизнес-поля
    timestamp,
    symbol,
    timeframe,
    open,
    high,
    low,
    close,
    volume,

    -- Метаданные Kafka
    _timestamp_ms AS _message_timestamp,
    _topic,
    _partition,
    _offset,

    -- Сведения об ошибках разбора JSON
    nullIf(_error, '') AS _error,
    _raw_message,

    -- Время загрузки записи в ClickHouse
    now64(3, 'Europe/Moscow') AS record_inserted_at

FROM staging.forex_queue;


-- Создание таблицы карантина отбракованных записей

CREATE TABLE IF NOT EXISTS staging.forex_errors
(
    -- Исходные бизнес-поля
    timestamp Nullable(String),
    symbol Nullable(String),
    timeframe Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String),

    -- Метаданные Kafka
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    -- Сведения об ошибках разбора JSON
    _error Nullable(String),
    _raw_message Nullable(String),

    -- Время загрузки исходной записи в сырой слой
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),

    -- Причина отбраковки
    error_reason LowCardinality(String),

    -- Время записи в карантин
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),

    -- Индекс для инкрементальной обработки
    INDEX raw_record_inserted_at_minmax
        raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY record_inserted_at;


-- Параметризованное представление корректных записей

CREATE VIEW IF NOT EXISTS staging.forex_valid_view
(
    event_time DateTime('UTC'),
    symbol LowCardinality(String),
    timeframe LowCardinality(String),
    open Decimal(18, 6),
    high Decimal(18, 6),
    low Decimal(18, 6),
    close Decimal(18, 6),
    volume Float64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,

    q0 AS
    (
        SELECT
            parseDateTimeBestEffortOrNull(
                nullIf(trimBoth(timestamp), ''), 'UTC'
            ) AS event_time,

            symbol,
            timeframe,

            toDecimal64OrNull(
                nullIf(trimBoth(open), ''), 6
            ) AS open_price,

            toDecimal64OrNull(
                nullIf(trimBoth(high), ''), 6
            ) AS high_price,

            toDecimal64OrNull(
                nullIf(trimBoth(low), ''), 6
            ) AS low_price,

            toDecimal64OrNull(
                nullIf(trimBoth(close), ''), 6
            ) AS close_price,

            toFloat64OrNull(
                nullIf(trimBoth(volume), '')
            ) AS volume_value,

            record_inserted_at

        FROM staging.forex_raw

        WHERE record_inserted_at > inserted_start
            AND record_inserted_at <= inserted_end
            AND _error IS NULL
    )

SELECT
    event_time,
    symbol,
    timeframe,
    open_price AS open,
    high_price AS high,
    low_price AS low,
    close_price AS close,
    volume_value AS volume,
    record_inserted_at AS raw_record_inserted_at

FROM q0

WHERE
    -- Проверка временной метки
    event_time IS NOT NULL

    -- Проверка финансового инструмента
    AND symbol IN ('EURUSD', 'GBPUSD', 'EURGBP', 'USDJPY', 'XAUUSD')

    -- Проверка временного интервала свечи
    AND timeframe = '15min'

    -- Проверка преобразования цен
    AND open_price IS NOT NULL
    AND high_price IS NOT NULL
    AND low_price IS NOT NULL
    AND close_price IS NOT NULL

    -- Проверка положительности цен
    AND open_price > 0
    AND high_price > 0
    AND low_price > 0
    AND close_price > 0

    -- Проверка согласованности цен
    AND high_price >= low_price
    AND open_price BETWEEN low_price AND high_price
    AND close_price BETWEEN low_price AND high_price

    -- Проверка объема
    AND volume_value IS NOT NULL
    AND isFinite(volume_value)
    AND volume_value >= 0;

-- Параметризованное представление ошибочных записей

CREATE VIEW IF NOT EXISTS staging.forex_errors_view
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,

    q0 AS
    (
        SELECT
            *,

            parseDateTimeBestEffortOrNull(
                nullIf(trimBoth(timestamp), ''), 'UTC'
            ) AS event_time,

            toDecimal64OrNull(
                nullIf(trimBoth(open), ''), 6
            ) AS open_price,

            toDecimal64OrNull(
                nullIf(trimBoth(high), ''), 6
            ) AS high_price,

            toDecimal64OrNull(
                nullIf(trimBoth(low), ''), 6
            ) AS low_price,

            toDecimal64OrNull(
                nullIf(trimBoth(close), ''), 6
            ) AS close_price,

            toFloat64OrNull(
                nullIf(trimBoth(volume), '')
            ) AS volume_value

        FROM staging.forex_raw

        WHERE record_inserted_at > inserted_start
            AND record_inserted_at <= inserted_end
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

    record_inserted_at AS raw_record_inserted_at,

    multiIf(
        -- Ошибка разбора JSON
        _error IS NOT NULL,
        'kafka_json_parse_error',

        -- Отсутствие обязательных значений
        empty(trimBoth(ifNull(timestamp, '')))
        OR empty(trimBoth(ifNull(symbol, '')))
        OR empty(trimBoth(ifNull(timeframe, '')))
        OR empty(trimBoth(ifNull(open, '')))
        OR empty(trimBoth(ifNull(high, '')))
        OR empty(trimBoth(ifNull(low, '')))
        OR empty(trimBoth(ifNull(close, '')))
        OR empty(trimBoth(ifNull(volume, ''))),
        'missing_required_field',

        -- Некорректная временная метка
        event_time IS NULL,
        'invalid_timestamp',

        -- Неизвестный финансовый инструмент
        symbol NOT IN ('EURUSD', 'GBPUSD', 'EURGBP', 'USDJPY', 'XAUUSD'),
        'invalid_symbol',

        -- Некорректный интервал свечи
        timeframe != '15min',
        'invalid_timeframe',

        -- Ошибка преобразования цен
        open_price IS NULL
        OR high_price IS NULL
        OR low_price IS NULL
        OR close_price IS NULL,
        'invalid_price',

        -- Ошибка преобразования объема
        volume_value IS NULL
        OR NOT isFinite(volume_value),
        'invalid_volume',

        -- Неположительная цена
        open_price <= 0
        OR high_price <= 0
        OR low_price <= 0
        OR close_price <= 0,
        'non_positive_price',

        -- Максимальная цена меньше минимальной
        high_price < low_price,
        'high_less_than_low',

        -- Цена за пределами диапазона свечи
        open_price < low_price
        OR open_price > high_price
        OR close_price < low_price
        OR close_price > high_price,
        'price_out_of_range',

        -- Отрицательный объем
        volume_value < 0,
        'negative_volume',

        -- Ошибки отсутствуют
        ''
    ) AS error_reason

FROM q0

WHERE error_reason != '';


-- Таблица очищенных свечей

CREATE TABLE IF NOT EXISTS storage.forex_clean
(
    -- Типизированные бизнес-поля
    event_time DateTime('UTC'),
    symbol LowCardinality(String),
    timeframe LowCardinality(String),
    open Decimal(18, 6),
    high Decimal(18, 6),
    low Decimal(18, 6),
    close Decimal(18, 6),
    volume Float64,

    -- Технические поля аудита
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),

    -- Индекс по времени события
    INDEX event_time_minmax event_time
        TYPE minmax GRANULARITY 1,

    -- Индекс по водяному знаку
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at
        TYPE minmax GRANULARITY 1,

    -- Проекция для суточной аналитики
    PROJECTION p_daily_symbol
    (
        SELECT
            toDate(event_time) AS event_date,
            symbol,
            count() AS candles,
            sum(volume) AS total_volume,
            avg(close) AS avg_close
        GROUP BY event_date, symbol
    )
)
ENGINE = MergeTree
PARTITION BY toYear(event_time)
ORDER BY (symbol, event_time);

-- Часовая витрина по финансовым инструментам

CREATE TABLE IF NOT EXISTS data_marts.forex_hourly_mart
(
    hour_start DateTime('UTC'),
    symbol LowCardinality(String),

    candles_state AggregateFunction(count),
    volume_state AggregateFunction(sum, Float64),
    close_state AggregateFunction(avg, Decimal(18, 6)),
    low_state AggregateFunction(min, Decimal(18, 6)),
    high_state AggregateFunction(max, Decimal(18, 6)),
    volume_p95_state AggregateFunction(
        quantileTDigest(0.95), Float64
    )
)
ENGINE = AggregatingMergeTree
PARTITION BY toYear(hour_start)
ORDER BY (symbol, hour_start);

-- Обновление часовой витрины при вставке в forex_clean

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_forex_hourly_mart
TO data_marts.forex_hourly_mart
AS
SELECT
    toStartOfHour(event_time, 'UTC') AS hour_start,
    symbol,

    countState() AS candles_state,
    sumState(volume) AS volume_state,
    avgState(close) AS close_state,
    minState(low) AS low_state,
    maxState(high) AS high_state,
    quantileTDigestState(0.95)(volume) AS volume_p95_state

FROM storage.forex_clean

GROUP BY
    hour_start,
    symbol;



-- Суточная витрина по финансовым инструментам

CREATE TABLE IF NOT EXISTS data_marts.forex_daily_mart
(
    event_date Date,
    symbol LowCardinality(String),

    candles_state AggregateFunction(count),
    volume_state AggregateFunction(sum, Float64),
    close_state AggregateFunction(avg, Decimal(18, 6)),
    low_state AggregateFunction(min, Decimal(18, 6)),
    high_state AggregateFunction(max, Decimal(18, 6)),
    volume_p95_state AggregateFunction(
        quantileTDigest(0.95), Float64
    )
)
ENGINE = AggregatingMergeTree
PARTITION BY toYear(event_date)
ORDER BY (symbol, event_date);


-- Обновление суточной витрины при вставке в forex_clean

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_forex_daily_mart
TO data_marts.forex_daily_mart
AS
SELECT
    toDate(event_time, 'UTC') AS event_date,
    symbol,

    countState() AS candles_state,
    sumState(volume) AS volume_state,
    avgState(close) AS close_state,
    minState(low) AS low_state,
    maxState(high) AS high_state,
    quantileTDigestState(0.95)(volume) AS volume_p95_state

FROM storage.forex_clean

GROUP BY
    event_date,
    symbol;
```

</details>

<details>
<summary>Проверка состава трех слоев в system.tables</summary>

```sql
SELECT database, name, engine
FROM system.tables
WHERE database IN ('staging', 'storage', 'data_marts')
ORDER BY indexOf(['staging', 'storage', 'data_marts'], database), name;
```

</details>

![Рисунок 5. Объекты трех слоев после выполнения DDL-скрипта](screenshots/05-ddl.png)

*Рисунок 5. Объекты трех слоев после выполнения DDL-скрипта*

## Генератор событий и Apache Kafka

[Генератор](scripts/stream_generator.py) нумерует строки подряд по всем пяти файлам. Если номер делится на 25, генератор удаляет закрывающую скобку JSON.
Если номер делится на 10, но не на 25, генератор подставляет `volume = "-1"`.

<details>
<summary>Преобразование одной строки CSV в событие</summary>

Первая строка данных из `EURUSD_15min.csv`

```csv
2012-01-11 01:30:00+00:00,1.27443,1.27473,1.27436,1.27471,1436.56
```

Сообщение для `staging.forex_queue` в формате `JSONEachRow`

```json
{"timestamp": "2012-01-11 01:30:00+00:00", "symbol": "EURUSD", "timeframe": "15min", "open": "1.27443", "high": "1.27473", "low": "1.27436", "close": "1.27471", "volume": "1436.56"}
```

</details>

За распределение сообщений по партициям отвечает `RoundRobinPartitioner` с `batch.size=0`.

![Рисунок 6. Структура топика Kafka](screenshots/06-kafka-topic.png)

*Рисунок 6. У топика `forex_stream` три партиции и фактор репликации 1*

Параметр `--skip` пропускает строки без сброса нумерации. Дальше генератор читает заданное число строк (`--limit`, по умолчанию 100) или все оставшиеся (`--all`).
Без `--send` он выводит сообщения в терминал. При отправке в Kafka паузу задает `--delay` (по умолчанию 0,5 с).

<details>
<summary>Полный код scripts/stream_generator.py</summary>

```python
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
```

</details>

### Движение смещений

Для контрольного прогона взяты первые 300 строк `EURUSD_15min.csv`. Первые 200 отправлены при выключенных DAG.
Их обработал основной DAG по расписанию. После включения управляющего DAG отправлены еще 100 строк, затем повторили отправку строк с 201 по 262.

![Рисунок 7. Смещения групп ClickHouse и Airflow во время передачи](screenshots/07-kafka-offsets.png)

*Рисунок 7. Во время второй отправки суммарный `LAG` по трем партициям составил 6 сообщений у ClickHouse и 38 у Airflow*

![Рисунок 8. Смещения обеих групп после завершения чтения](screenshots/08-kafka-lag-zero.png)

*Рисунок 8. После повторной отправки `LAG = 0` во всех партициях обеих групп*

<details>
<summary>Проверка смещений Kafka в сыром слое</summary>

```sql
SELECT
    _partition, min(_offset) AS first_offset, max(_offset) AS last_offset,
    count() AS raw_rows, uniqExact(_offset) AS unique_offsets
FROM staging.forex_raw
GROUP BY _partition
ORDER BY _partition;
```

</details>

![Количество строк и уникальных смещений по партициям](screenshots/08-partitions.png)

*Рисунок 8а. В `staging.forex_raw` попало 362 сообщения (119 + 121 + 122). Внутри партиций смещения не повторяются*

## Управление загрузкой в Airflow

В [управляющем DAG](airflow/dags/forex_kafka_watcher_dag.py) функция [check_kafka_message](airflow/dags/forex_kafka_callbacks.py) реагирует и на поврежденный JSON.
Сенсор не фиксирует смещение (`commit_offset=False`), поэтому задаче `consume_microbatch` доступно и первое сообщение.

![Рисунок 9. Ожидание нового сообщения в AwaitMessageSensor](screenshots/09-airflow-sensor.png)

*Рисунок 9. Состояние `deferred` у `AwaitMessageSensor` перед отправкой следующей порции*

При первом запуске `ConsumeFromTopicOperator` прочитал 200 сообщений, которые ClickHouse уже сохранил.

![Окончание чтения и подтверждение смещений в логе consume_microbatch](screenshots/10-airflow-consume.png)

*Рисунок 10. В конце лога `consume_microbatch` видна фиксация смещений всей пачки (`committing offset at end_of_operator`)*

![Рисунок 11. Ожидание завершения ETL в TriggerDagRunOperator](screenshots/11-airflow-trigger.png)

*Рисунок 11. `TriggerDagRunOperator` ожидает завершения `forex_incremental_etl_dag` в состоянии `deferred`*

<details>
<summary>Управляющий DAG (forex_kafka_watcher_dag.py)</summary>

```python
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
```

</details>

<details>
<summary>Функции сенсора и оператора чтения (forex_kafka_callbacks.py)</summary>

```python
import logging


def check_kafka_message(message):
    """Сообщение с поврежденным JSON тоже должно запускать обработку."""
    if message is None or message.error() or not message.value():
        return False

    logging.info(
        "[Triggerer] topic=%s partition=%s offset=%s",
        message.topic(), message.partition(), message.offset(),
    )
    return True


def process_consumed_batch(message):
    """Оператор вызывает функцию для каждого сообщения контрольной пачки."""
    if message.error():
        raise RuntimeError(f"Ошибка чтения Kafka: {message.error()}")

    logging.info(
        "[Consumed] topic=%s partition=%s offset=%s",
        message.topic(), message.partition(), message.offset(),
    )
```

</details>

## Результаты загрузки и карантин ошибок

[Основной DAG](airflow/dags/forex_incremental_etl_dag.py) запускается по событию Kafka или по расписанию `@daily`.
Обе задачи загрузки читают один интервал `(start_ms, end_ms]` по времени поступления в `staging.forex_raw`.

![Границы и начальные счетчики порции в XCom](screenshots/12-batch.png)

*Рисунок 11а. XCom первой порции. После границ `end_ms` и `start_ms` идут счетчики `raw` (200), `clean` (0) и `errors` (0) до загрузки*

<details>
<summary>Инкрементальная загрузка (forex_incremental_etl_dag.py)</summary>

```python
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
            raise ValueError("Некорректный интервал или счетчик вставки.")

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
```

</details>

### Первая загрузка

Задача `check_results` сверяет с `raw` число новых и ранее записанных строк за тот же интервал.
Только при совпадении она сохраняет `end_ms` в `forex_etl_watermark_ms`.

![Рисунок 12. Число строк, загруженных в storage](screenshots/12-xcom-valid.png)

*Рисунок 12. Задача `load_valid_data` добавила 176 строк в `storage.forex_clean`*

![Рисунок 13. Число строк, помещенных в карантин](screenshots/13-xcom-errors.png)

*Рисунок 13. Задача `load_error_data` отправила 24 сообщения в `staging.forex_errors`*

![Рисунок 14. Итог проверки в задаче check_results](screenshots/14-xcom-check.png)

*Рисунок 14. Задача `check_results` подтвердила баланс первой порции (176 + 24 = 200)*

### Причины отбраковки

<details>
<summary>SQL-запрос к карантину за интервал контрольного запуска</summary>

```sql
SELECT
    error_reason,
    count() AS err_cnt
FROM staging.forex_errors
WHERE raw_record_inserted_at > fromUnixTimestamp64Milli(0, 'Europe/Moscow')
  AND raw_record_inserted_at <= fromUnixTimestamp64Milli(1798486760921, 'Europe/Moscow')
GROUP BY error_reason
ORDER BY err_cnt DESC;
```

</details>

![Рисунок 15. Количество отклоненных сообщений по причинам](screenshots/15-quarantine.png)

*Рисунок 15. В карантине 16 сообщений с отрицательным объемом и 8 с ошибкой разбора JSON*

<details>
<summary>По одному сообщению из карантина на каждую причину</summary>

```sql
SELECT
    _partition, _offset, error_reason, volume, left(_error, 57) AS parse_error,
    right(_raw_message, 20) AS payload_end
FROM staging.forex_errors
ORDER BY error_reason, _partition, _offset
LIMIT 1 BY error_reason;
```

</details>

![Примеры сообщений с ошибками из staging.forex_errors](screenshots/15-error-examples.png)

*Рисунок 15а. В одном сообщении отсутствует закрывающая скобка JSON, в другом `volume = "-1"`*

## Баланс строк и повторный запуск

[Запросы проверки ETL](sql/etl_checks.sql) отбирают строки первой порции по `record_inserted_at` в сыром слое и по `raw_record_inserted_at` в очищенной таблице и карантине.

<details>
<summary>SQL-запрос для проверки баланса одной порции</summary>

```sql
WITH
    fromUnixTimestamp64Milli(0, 'Europe/Moscow') AS t_start,
    fromUnixTimestamp64Milli(1798486760921, 'Europe/Moscow') AS t_end
SELECT
    toString(t_start, 'Europe/Moscow') AS start_msk,
    toString(t_end, 'Europe/Moscow') AS end_msk,
    sumIf(n, layer = 'raw') AS raw_rows,
    sumIf(n, layer = 'clean') AS clean_rows,
    sumIf(n, layer = 'errors') AS error_rows,
    raw_rows - clean_rows - error_rows AS difference
FROM
(
    SELECT 'raw' AS layer, toInt64(count()) AS n
    FROM staging.forex_raw
    WHERE record_inserted_at > t_start AND record_inserted_at <= t_end
    UNION ALL
    SELECT 'clean', toInt64(count())
    FROM storage.forex_clean
    WHERE raw_record_inserted_at > t_start AND raw_record_inserted_at <= t_end
    UNION ALL
    SELECT 'errors', toInt64(count())
    FROM staging.forex_errors
    WHERE raw_record_inserted_at > t_start AND raw_record_inserted_at <= t_end
);
```

</details>

![Рисунок 16. Баланс исходных, принятых и отклоненных записей](screenshots/16-balance.png)

*Рисунок 16. Результат SQL совпал со счетчиками XCom. Расхождение равно нулю*

### Проверка витрин

Для EURUSD за 12 января 2012 года суточные показатели сверены с прямым расчетом по `storage.forex_clean`.
Часовая витрина проверена за период с 10:00 до 11:00 UTC того же дня.

<details>
<summary>Контрольный расчет по storage и чтение состояний из data_marts</summary>

```sql
WITH
    toDateTime('2012-01-12 10:00:00', 'UTC') AS h,
    toDate(h, 'UTC') AS d
SELECT
    period_utc,
    src,
    symbol,
    candles,
    round(total_volume, 2) AS volume_sum,
    round(avg_close, 6) AS close_mean,
    min_price,
    max_price,
    round(p95, 2) AS volume_p95
FROM
(
    SELECT
        toString(h, 'UTC') AS period_utc, 'clean' AS src, symbol,
        count() AS candles,
        sum(volume) AS total_volume,
        avg(close) AS avg_close,
        min(low) AS min_price,
        max(high) AS max_price,
        quantileTDigest(0.95)(volume) AS p95
    FROM storage.forex_clean
    WHERE symbol = 'EURUSD'
      AND event_time >= h AND event_time < h + INTERVAL 1 HOUR
    GROUP BY symbol
    UNION ALL
    SELECT
        toString(h, 'UTC') AS period_utc, 'hourly_mart' AS src, symbol,
        countMerge(candles_state) AS candles,
        sumMerge(volume_state) AS total_volume,
        avgMerge(close_state) AS avg_close,
        minMerge(low_state) AS min_price,
        maxMerge(high_state) AS max_price,
        quantileTDigestMerge(0.95)(volume_p95_state) AS p95
    FROM data_marts.forex_hourly_mart
    WHERE symbol = 'EURUSD'
      AND hour_start = h
    GROUP BY symbol
    UNION ALL
    SELECT
        toString(d) AS period_utc, 'clean' AS src, symbol,
        count() AS candles,
        sum(volume) AS total_volume,
        avg(close) AS avg_close,
        min(low) AS min_price,
        max(high) AS max_price,
        quantileTDigest(0.95)(volume) AS p95
    FROM storage.forex_clean
    WHERE symbol = 'EURUSD'
      AND event_time >= toDateTime(d, 'UTC') AND event_time < toDateTime(d, 'UTC') + INTERVAL 1 DAY
    GROUP BY symbol
    UNION ALL
    SELECT
        toString(d) AS period_utc, 'daily_mart' AS src, symbol,
        countMerge(candles_state) AS candles,
        sumMerge(volume_state) AS total_volume,
        avgMerge(close_state) AS avg_close,
        minMerge(low_state) AS min_price,
        maxMerge(high_state) AS max_price,
        quantileTDigestMerge(0.95)(volume_p95_state) AS p95
    FROM data_marts.forex_daily_mart
    WHERE symbol = 'EURUSD'
      AND event_date = d
    GROUP BY symbol
)
ORDER BY length(period_utc) DESC, src;
```

</details>

![Рисунок 17. Проверка агрегатов витрин по очищенным данным](screenshots/17-marts.png)

*Рисунок 17. Все шесть показателей совпали с прямым расчетом за час (4 свечи) и за сутки (85 свечей)*

**Таблица 3. Результаты трех загрузок**

| Этап загрузки | Строки CSV | Прирост `raw` | Прирост `clean` | Прирост `errors` |
| --- | --- | ---: | ---: | ---: |
| Первая загрузка | 1-200 | 200 | 176 | 24 |
| Событийная загрузка | 201-300 | 100 | 88 | 12 |
| Повторная публикация | 201-262 | 62 | 55 | 7 |
| **Итого** | | **362** | **319** | **43** |

<details>
<summary>Проверка общего баланса и числа свечей в витринах</summary>

```sql
SELECT
    (SELECT count() FROM staging.forex_raw) AS raw_rows,
    (SELECT count() FROM storage.forex_clean) AS clean_rows,
    (SELECT count() FROM staging.forex_errors) AS error_rows,
    (SELECT countMerge(candles_state) FROM data_marts.forex_hourly_mart) AS hourly_candles,
    (SELECT countMerge(candles_state) FROM data_marts.forex_daily_mart) AS daily_candles,
    toInt64(raw_rows) - toInt64(clean_rows) - toInt64(error_rows) AS difference;
```

</details>

![Сверка общего числа сообщений с результатами загрузки и витринами](screenshots/18-totals.png)

*Рисунок 18. Из 362 сообщений принято 319, отклонено 43. Обе витрины учитывают по 319 свечей*

### Повторный запуск ETL

После первой загрузки основной DAG дважды запускался с остановленным генератором.
Оба раза сенсор `wait_for_new_raw_data` перешел в `skipped`. В `raw` осталось 200 строк, в `clean` 176, в `errors` 24.

## Производительность запросов

Замеры проводились при остановленном генераторе на 362 сообщениях в `raw` и 319 строках в `clean`.
Для сравнения выбран EURUSD за 12 января 2012 года (UTC). Повторно отправленные свечи относятся к 13 января.

<details>
<summary>Расчет суточных показателей EURUSD по трем слоям</summary>

```sql
-- Вариант 1. Сырой слой с правилами проверки качества
SELECT
    queryID() AS query_id,
    toDate(event_time) AS event_date,
    symbol,
    count() AS candles,
    sum(volume) AS total_volume,
    avg(close) AS avg_close
FROM staging.forex_valid_view(
    inserted_at_start = '1970-01-01 03:00:00.000',
    inserted_at_end = '2026-12-29 03:20:47.419'
)
WHERE symbol = 'EURUSD'
  AND toDate(event_time) = '2012-01-12'
GROUP BY event_date, symbol
SETTINGS use_query_cache = 0;

-- Вариант 2. Типизированная таблица без skip-индексов и проекции
SELECT
    queryID() AS query_id,
    toDate(event_time) AS event_date,
    symbol,
    count() AS candles,
    sum(volume) AS total_volume,
    avg(close) AS avg_close
FROM storage.forex_clean
WHERE symbol = 'EURUSD'
  AND toDate(event_time) = '2012-01-12'
GROUP BY event_date, symbol
SETTINGS use_query_cache = 0,
    optimize_use_projections = 0, use_skip_indexes = 0;

-- Вариант 3. Типизированная таблица со skip-индексами
SELECT
    queryID() AS query_id,
    toDate(event_time) AS event_date,
    symbol,
    count() AS candles,
    sum(volume) AS total_volume,
    avg(close) AS avg_close
FROM storage.forex_clean
WHERE symbol = 'EURUSD'
  AND toDate(event_time) = '2012-01-12'
GROUP BY event_date, symbol
SETTINGS use_query_cache = 0,
    optimize_use_projections = 0, use_skip_indexes = 1;

-- Вариант 4. Типизированная таблица с проекцией
SELECT
    queryID() AS query_id,
    toDate(event_time) AS event_date,
    symbol,
    count() AS candles,
    sum(volume) AS total_volume,
    avg(close) AS avg_close
FROM storage.forex_clean
WHERE symbol = 'EURUSD'
  AND toDate(event_time) = '2012-01-12'
GROUP BY event_date, symbol
SETTINGS use_query_cache = 0,
    optimize_use_projections = 1, use_skip_indexes = 0;

-- Вариант 5. Суточная витрина
SELECT
    queryID() AS query_id,
    event_date,
    symbol,
    countMerge(candles_state) AS candles,
    sumMerge(volume_state) AS total_volume,
    avgMerge(close_state) AS avg_close
FROM data_marts.forex_daily_mart
WHERE symbol = 'EURUSD'
  AND event_date = '2012-01-12'
GROUP BY event_date, symbol
SETTINGS use_query_cache = 0;
```

</details>

Все пять запросов вернули по 85 свечей. После округления суммарный объем составил **299 785,00**, средняя цена закрытия **1,276466**.

### Время и объем чтения

Каждый запрос выполнен пять раз с `use_query_cache = 0`. Первый круг считаем прогревом. Медиана рассчитана по четырем оставшимся замерам из `system.query_log`.

**Таблица 4. Результаты четырех замеров после прогрева**

| Вариант | `query_duration_ms`, мс | Медиана, мс | `read_rows` за запуск | `read_bytes` за запуск |
| --- | --- | ---: | ---: | ---: |
| 1. Сырой слой через `forex_valid_view` | 8, 13, 19, 9 | 11 | 362 | 56 731 |
| 2. `forex_clean` без skip-индексов и проекции | 3, 2, 1, 2 | 2 | 176 | 3 696 |
| 3. `forex_clean` со skip-индексами | 2, 1, 2, 2 | 2 | 176 | 3 696 |
| 4. `forex_clean` с проекцией | 2, 1, 2, 2 | 2 | 3 | 201 |
| 5. Суточная витрина | 2, 17, 2, 2 | 2 | 3 | 201 |

Во всех четырех замерах варианта 4 в поле `projections` указана `storage.forex_clean.p_daily_symbol`.

<details>
<summary>Выборка из system.query_log по пяти query_id прогревочного круга</summary>

```sql
WITH [
    'fa12580a-72ed-4532-b6e6-33924968abc2',
    'ee60f693-2007-401b-a5cf-a656ca5f299c',
    '8d5a7d10-c9e1-4ea6-916f-3582751e3d2b',
    'fc097543-45fe-46c5-8569-0e5a4aaa9b95',
    '32e32aef-15c8-455e-b8b2-928abdab82dc'
] AS ids
SELECT
    indexOf(ids, query_id) AS variant,
    query_id, query_duration_ms, read_rows, read_bytes, projections
FROM system.query_log
WHERE type = 'QueryFinish' AND query_id IN ids
ORDER BY variant
SETTINGS use_query_cache = 0;
```

</details>

![Метрики прогревочного круга](screenshots/19-query-log.png)

*Рисунок 19. Метрики прогревочного круга из `system.query_log`*

<details>
<summary>Четыре круга измерений после прогрева</summary>

![Первый круг измерений после прогрева](screenshots/19-query-log-2.png)

*Рисунок 19а. Первый круг измерений после прогрева*

![Второй круг измерений после прогрева](screenshots/19-query-log-3.png)

*Рисунок 19б. Второй круг измерений после прогрева*

![Третий круг измерений после прогрева](screenshots/19-query-log-4.png)

*Рисунок 19в. Третий круг измерений после прогрева*

![Четвертый круг измерений после прогрева](screenshots/19-query-log-5.png)

*Рисунок 19г. Четвертый круг измерений после прогрева*

</details>

### Проверка плана выполнения

<details>
<summary>Проверка отбора гранул и выбора проекции</summary>

```sql
-- Вариант 3. Чтение со skip-индексами
EXPLAIN indexes = 1
SELECT
    queryID() AS query_id,
    toDate(event_time) AS event_date,
    symbol,
    count() AS candles,
    sum(volume) AS total_volume,
    avg(close) AS avg_close
FROM storage.forex_clean
WHERE symbol = 'EURUSD'
  AND toDate(event_time) = '2012-01-12'
GROUP BY event_date, symbol
SETTINGS use_query_cache = 0,
    optimize_use_projections = 0, use_skip_indexes = 1;

-- Вариант 4. Чтение с проекцией
EXPLAIN indexes = 1
SELECT
    queryID() AS query_id,
    toDate(event_time) AS event_date,
    symbol,
    count() AS candles,
    sum(volume) AS total_volume,
    avg(close) AS avg_close
FROM storage.forex_clean
WHERE symbol = 'EURUSD'
  AND toDate(event_time) = '2012-01-12'
GROUP BY event_date, symbol
SETTINGS use_query_cache = 0,
    optimize_use_projections = 1, use_skip_indexes = 0;
```

</details>

![Рисунок 20. Отбор гранул и проверка индекса event_time_minmax](screenshots/20-explain-indexes.png)

*Рисунок 20. Отбор гранул при чтении из `storage.forex_clean` без проекции*

На этапе `MinMax` ClickHouse исключил две из трех гранул. Индекс `event_time_minmax` не отсеял оставшуюся гранулу (`Granules: 1/1`).
Поэтому варианты 2 и 3 прочитали одинаковый объем данных.

![Рисунок 21. Выбор проекции p_daily_symbol при расчете суточных показателей](screenshots/21-explain-projection.png)

*Рисунок 21. Чтение из проекции `p_daily_symbol`*

В плане варианта 4 указан `ReadFromMergeTree (p_daily_symbol)`. Проекция и суточная витрина уже содержат агрегаты.
Оба запроса прочитали по 3 строки (201 байт) вместо 176 строк (3 696 байт).




## Полный прогон датасета

На отдельном стенде выполнена загрузка всех пяти CSV-файлов
без повторной отправки сообщений.

![Чтение сообщений Kafka](screenshots/22-full-kafka-progress.png)

*Рисунок 22. LAG группы ClickHouse равен нулю, у группы Airflow осталось 1 399 191 непрочитанное сообщение*

![Смещения групп потребителей](screenshots/22-full-kafka.png)

*Рисунок 22а. LAG обеих групп потребителей равен нулю*

![Смещения по партициям](screenshots/22-full-partitions.png)

*Рисунок 22б. В каждой партиции по 666 397 сообщений без пропусков и повторов смещений*

![Результаты полной загрузки](screenshots/23-full-balance.png)

*Рисунок 23. Баланс записей после полной загрузки*

Из 1 999 191 сообщения принято 1 759 288, в карантин
направлено 239 903. Количество свечей в обеих витринах
совпадает с количеством записей в `storage.forex_clean`.

![Распределение записей по инструментам](screenshots/24-full-symbols.png)

*Рисунок 24. Количество принятых свечей по каждому инструменту*

![Причины отбраковки](screenshots/25-full-errors.png)

*Рисунок 25. В карантине 159 936 записей с отрицательным объемом и 79 967 ошибок JSON*

### Сравнение производительности запросов

Для сравнения использованы те же пять запросов по EURUSD за 12 января 2012 года.
Верхняя граница загрузки для первого варианта составила `2026-12-30 05:51:22.401`.

![План выполнения запроса с индексом](screenshots/26-full-explain.png)

*Рисунок 26. Отбор гранул с включенным пропускающим индексом*

`MinMax` сократил количество гранул с 226 до 17,
первичный ключ оставил одну гранулу. Индекс
`event_time_minmax` дополнительно гранулы не исключил.

![План выполнения запроса с проекцией](screenshots/27-full-projection.png)

*Рисунок 27. Чтение одной из трех гранул проекции `p_daily_symbol`*

После прогрева выполнено четыре замера каждого варианта с отключенным кешем запросов.

![Прогрев запросов](screenshots/28-full-query-log.png)

*Рисунок 28. Прогрев пяти вариантов запроса на полном датасете*

<details>
<summary>Результаты четырех замеров</summary>

![Первый замер](screenshots/28-full-query-log-2.png)

*Рисунок 28а. Первый замер после прогрева*

![Второй замер](screenshots/28-full-query-log-3.png)

*Рисунок 28б. Второй замер после прогрева*

![Третий замер](screenshots/28-full-query-log-4.png)

*Рисунок 28в. Третий замер после прогрева*

![Четвертый замер](screenshots/28-full-query-log-5.png)

*Рисунок 28г. Четвертый замер после прогрева*

</details>

*Таблица 5. Результаты замеров на полном датасете*

| Вариант | Время четырех запусков, мс | Медиана, мс | Прочитано строк | Прочитано байт |
|---|---|---:|---:|---:|
| Исходные данные | 461, 474, 489, 492 | 481,5 | 1 999 191 | 314 042 933 |
| Без пропускающего индекса и проекции | 3, 2, 3, 4 | 3 | 8 192 | 172 032 |
| С пропускающим индексом | 2, 2, 2, 2 | 2 | 8 192 | 172 032 |
| С проекцией | 4, 3, 2, 2 | 2,5 | 294 | 19 698 |
| Дневная витрина | 2, 3, 2, 2 | 2 | 1 735 | 116 245 |

Минимальная медиана времени выполнения составила 2 мс у запроса с пропускающим индексом и у запроса к дневной витрине.
Наименьший объем данных прочитан при использовании проекции.

## Выводы

На контрольной выборке два повторных запуска ETL без новых сообщений не добавили строк.
При повторной публикации 62 сообщений Kafka присвоила им новые смещения, и 55 свечей повторно попали в `forex_clean`.
В результате из 319 принятых записей 264 соответствуют уникальным свечам.

При полном прогоне обработано 1 999 191 сообщение. В `forex_clean` загружено 1 759 288 записей, в карантин направлено 239 903.
Количество свечей в часовой и суточной витринах совпало с количеством принятых записей. 
Обе группы потребителей Kafka завершили чтение с `LAG = 0`.

При переходе от сырого слоя к очищенной таблице медиана времени запроса на контрольной выборке снизилась с 11 до 2 мс, на полном датасете с 481,5 до 3 мс.
В обоих прогонах пропускающий индекс не сократил объем чтения.
На полном датасете проекция `p_daily_symbol` уменьшила объем чтения со 172 032 до 19 698 байт.