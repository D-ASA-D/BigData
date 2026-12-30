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