-- Причины отбраковки в карантине.
SELECT
    error_reason,
    count() AS err_cnt
FROM staging.forex_errors
WHERE raw_record_inserted_at > fromUnixTimestamp64Milli(0, 'Europe/Moscow')
  AND raw_record_inserted_at <= fromUnixTimestamp64Milli(1798486760921, 'Europe/Moscow')
GROUP BY error_reason
ORDER BY err_cnt DESC;

-- Баланс исходных, корректных и ошибочных строк.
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

-- Сверка EURUSD за 12 января 2012 года и за час с 10:00 до 11:00 UTC.
-- Время события приводится к UTC. Витрины объединяют все порции за окно.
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
