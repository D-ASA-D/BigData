-- Создание таблицы для первичной загрузки CSV-файлов

CREATE TABLE IF NOT EXISTS default.forex_csv_profile
(
    source_file String,
    timestamp Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow')
)
ENGINE = MergeTree
ORDER BY tuple();

-- Проверка структуры таблицы

DESCRIBE TABLE default.forex_csv_profile;

-- Проверка количества записей

SELECT count() AS total_rows
FROM default.forex_csv_profile;

-- Количество загруженных записей по исходным файлам

SELECT
    source_file,
    count() AS rows_count
FROM default.forex_csv_profile
GROUP BY source_file
ORDER BY source_file;

-- Общее количество загруженных записей

SELECT
    count() AS total_rows
FROM default.forex_csv_profile;

-- Проверка физических частей таблицы

SELECT
    database,
    table,
    partition,
    count() AS active_parts,
    sum(rows) AS physical_rows,
    formatReadableSize(sum(bytes_on_disk)) AS size_on_disk
FROM system.parts
WHERE database = 'default'
    AND table = 'forex_csv_profile'
    AND active = 1
GROUP BY
    database,
    table,
    partition
ORDER BY
    database,
    table,
    partition;


-- Определение объема выборки и временных границ по файлам

WITH parseDateTimeBestEffortOrNull(timestamp, 'UTC') AS event_time

SELECT
    source_file,
    count() AS rows_count,
    toString(min(event_time), 'UTC') AS first_datetime,
    toString(max(event_time), 'UTC') AS last_datetime,
    countIf(isNull(event_time)) AS invalid_datetime
FROM default.forex_csv_profile
GROUP BY source_file
ORDER BY source_file;

-- Общий объем выборки и проверка временных меток

WITH parseDateTimeBestEffortOrNull(timestamp, 'UTC') AS event_time

SELECT
    count() AS total_rows,
    toString(min(event_time), 'UTC') AS first_datetime,
    toString(max(event_time), 'UTC') AS last_datetime,
    countIf(isNull(event_time)) AS invalid_datetime,
    countIf(
        NOT endsWith(ifNull(timestamp, ''), '+00:00')
    ) AS without_utc_suffix
FROM default.forex_csv_profile;

-- Проверка пропущенных значений по каждому файлу

SELECT
    source_file,
    count() AS total_rows,
    countIf(empty(trimBoth(ifNull(timestamp, '')))) AS missing_timestamp,
    countIf(empty(trimBoth(ifNull(open, '')))) AS missing_open,
    countIf(empty(trimBoth(ifNull(high, '')))) AS missing_high,
    countIf(empty(trimBoth(ifNull(low, '')))) AS missing_low,
    countIf(empty(trimBoth(ifNull(close, '')))) AS missing_close,
    countIf(empty(trimBoth(ifNull(volume, '')))) AS missing_volume
FROM default.forex_csv_profile
GROUP BY source_file
ORDER BY source_file;

-- Проверка дубликатов по бизнес-ключу

WITH parseDateTimeBestEffortOrNull(timestamp, 'UTC') AS event_time

SELECT
    source_file,
    count() AS total_rows,
    uniqExact(event_time) AS unique_timestamps,
    count(event_time) - uniqExact(event_time) AS duplicate_rows
FROM default.forex_csv_profile
GROUP BY source_file
ORDER BY source_file;

-- Поиск повторяющихся временных меток

SELECT
    source_file,
    parseDateTimeBestEffortOrNull(timestamp, 'UTC') AS event_time,
    count() AS repetitions
FROM default.forex_csv_profile
GROUP BY
    source_file,
    event_time
HAVING count() > 1
ORDER BY repetitions DESC
LIMIT 20;

-- Сводные результаты профилирования исходных CSV-файлов

WITH parseDateTimeBestEffortOrNull(timestamp, 'UTC') AS event_time

SELECT
    source_file,
    count() AS total_rows,
    toString(min(event_time), 'UTC') AS first_datetime,
    toString(max(event_time), 'UTC') AS last_datetime,
    countIf(isNull(event_time)) AS invalid_datetime,
    countIf(
        empty(trimBoth(ifNull(timestamp, '')))
        OR empty(trimBoth(ifNull(open, '')))
        OR empty(trimBoth(ifNull(high, '')))
        OR empty(trimBoth(ifNull(low, '')))
        OR empty(trimBoth(ifNull(close, '')))
        OR empty(trimBoth(ifNull(volume, '')))
    ) AS rows_with_missing,
    count(event_time) - uniqExact(event_time) AS duplicate_rows
FROM default.forex_csv_profile
GROUP BY source_file
ORDER BY source_file;

-- Проверка преобразования числовых полей

SELECT
    source_file,
    count() AS total_rows,
    countIf(isNull(toDecimal64OrNull(open, 6))) AS invalid_open,
    countIf(isNull(toDecimal64OrNull(high, 6))) AS invalid_high,
    countIf(isNull(toDecimal64OrNull(low, 6))) AS invalid_low,
    countIf(isNull(toDecimal64OrNull(close, 6))) AS invalid_close,
    countIf(ifNull(isFinite(toFloat64OrNull(volume)), 0) = 0) AS invalid_volume
FROM default.forex_csv_profile
GROUP BY source_file
ORDER BY source_file;

-- Минимальные и максимальные значения показателей

SELECT
    source_file,
    min(toDecimal64OrNull(open, 6)) AS min_open,
    max(toDecimal64OrNull(open, 6)) AS max_open,
    min(toDecimal64OrNull(high, 6)) AS min_high,
    max(toDecimal64OrNull(high, 6)) AS max_high,
    min(toDecimal64OrNull(low, 6)) AS min_low,
    max(toDecimal64OrNull(low, 6)) AS max_low,
    min(toDecimal64OrNull(close, 6)) AS min_close,
    max(toDecimal64OrNull(close, 6)) AS max_close,
    min(toFloat64OrNull(volume)) AS min_volume,
    max(toFloat64OrNull(volume)) AS max_volume
FROM default.forex_csv_profile
GROUP BY source_file
ORDER BY source_file;

-- Проверка неположительных цен и объемов

SELECT
    source_file,
    countIf(toDecimal64OrNull(open, 6) <= 0) AS non_positive_open,
    countIf(toDecimal64OrNull(high, 6) <= 0) AS non_positive_high,
    countIf(toDecimal64OrNull(low, 6) <= 0) AS non_positive_low,
    countIf(toDecimal64OrNull(close, 6) <= 0) AS non_positive_close,
    countIf(toFloat64OrNull(volume) < 0) AS negative_volume,
    countIf(toFloat64OrNull(volume) = 0) AS zero_volume
FROM default.forex_csv_profile
GROUP BY source_file
ORDER BY source_file;
