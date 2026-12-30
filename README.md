# ЛР8. Запуск конвейера котировок

На сервере должны быть свободны порты `8123`, `9000`, `9181` и `8080`.

Выберите один из двух вариантов запуска. Каждый выполняется на чистом стенде.

- [Контрольный запуск](#контрольный-запуск) для проверки работы конвейера на 200 сообщениях.
- [Полный прогон датасета](#полный-прогон-датасета) на 1 999 191 сообщении.

<details>
<summary>Доступ с хоста к виртуальной машине через SSH</summary>

На хосте откройте отдельный терминал. Вместо `dasad` укажите имя пользователя ВМ.

```bash
ssh -N -p 2222 \
  -L 18128:127.0.0.1:8123 \
  -L 18080:127.0.0.1:8080 \
  dasad@127.0.0.1
```

</details>

## Контрольный запуск

### 1. Получение проекта

```bash
git clone https://github.com/D-ASA-D/BigData.git bigdata-lab8
cd bigdata-lab8
```

### 2. Подготовка каталогов

```bash
mkdir -p data
mkdir -p clickhouse/fs/volumes/clickhouse-node-01/{db,log}
mkdir -p clickhouse/fs/volumes/clickhouse-keeper-01/{clickhouse,log}
mkdir -p kafka/fs/volumes/kafka-data
mkdir -p airflow/{dags,logs,plugins}
mkdir -p airflow/volumes/postgres

find clickhouse/fs/volumes kafka/fs/volumes -type d -exec chmod 775 {} +
chmod 775 airflow/dags airflow/logs airflow/plugins

printf 'AIRFLOW_UID=%s\n' "$(id -u)" > .env
```

### 3. Скачивание датасета

Скачайте пять CSV-файлов из [датасета](https://huggingface.co/datasets/Rogendo/forex-dukas-copy) в `data/`.

```bash
url="https://huggingface.co/datasets/Rogendo/forex-dukas-copy/resolve/3507e5e8e906213e1502d45480f60a1cb0104967/data"
for symbol in EURUSD GBPUSD EURGBP USDJPY XAUUSD; do
  file="${symbol}_15min.csv"
  if [ ! -s "data/$file" ]; then
    curl -fL --retry 3 "$url/$file" -o "data/$file.part" || break
    mv "data/$file.part" "data/$file" || break
  fi
done
```

Количество строк без учета заголовков.

```bash
awk 'FNR > 1 {n++} END {print n}' data/*_15min.csv
```

Должно быть 1 999 191.

### 4. Сборка и запуск стенда

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  build airflow-init

sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  up -d --no-build

sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  ps -a
```

### 5. Создание топика Kafka

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --if-not-exists \
  --topic forex_stream \
  --partitions 3 \
  --replication-factor 1
```

Выведите параметры созданного топика.

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --describe \
  --topic forex_stream
```

### 6. Создание схемы ClickHouse

Подключитесь к ClickHouse через DBeaver.

| Параметр | Значение |
|---|---|
| Host | `127.0.0.1` |
| Port | `8123` |
| Database | `default` |
| Username | `admin` |
| Password | `admin` |

Для подключения через SSH-туннель используйте порт `18128`.

Выполните все 14 команд из [sql/init.sql](sql/init.sql).

### 7. Создание подключений Airflow

Выполните команды ниже или создайте подключения через интерфейс Airflow по [инструкции в конце README](#дополнительно).

Подключение к ClickHouse.

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T airflow-scheduler airflow connections add click_test \
  --conn-type clickhouse \
  --conn-host clickhouse-single-node \
  --conn-port 8123 \
  --conn-login admin \
  --conn-password admin
```

Подключение к Kafka.

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T airflow-scheduler airflow connections add kafka_default \
  --conn-type kafka \
  --conn-extra '{
    "bootstrap.servers": "kafka:9092",
    "group.id": "airflow_kafka_watcher_group",
    "security.protocol": "PLAINTEXT",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": false
  }'
```

### 8. Запуск DAG

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T airflow-scheduler airflow dags unpause forex_incremental_etl_dag

sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T airflow-scheduler airflow dags unpause forex_kafka_watcher_dag
```

Откройте [Airflow](http://127.0.0.1:8080) или [Airflow через SSH-туннель](http://127.0.0.1:18080).
Логин и пароль `airflow`.

### 9. Отправка сообщений в Kafka

Отправьте в топик `forex_stream` первые 200 строк.

```bash
sudo -v && python3 scripts/stream_generator.py --send --limit 200
```

### 10. Проверка смещений Kafka

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --describe \
  --group clickhouse_forex_group \
  --group airflow_kafka_watcher_group
```

### 11. Проверка баланса записей

Выполните запрос общего баланса.

```sql
SELECT
    (SELECT count() FROM staging.forex_raw) AS raw_rows,
    (SELECT count() FROM storage.forex_clean) AS clean_rows,
    (SELECT count() FROM staging.forex_errors) AS error_rows,
    (SELECT countMerge(candles_state)
     FROM data_marts.forex_hourly_mart) AS hourly_candles,
    (SELECT countMerge(candles_state)
     FROM data_marts.forex_daily_mart) AS daily_candles,
    toInt64(raw_rows) - toInt64(clean_rows)
        - toInt64(error_rows) AS difference;
```

Ожидаемые результаты после одной отправки

| Показатель | Значение |
|---|---:|
| raw_rows | 200 |
| clean_rows | 176 |
| error_rows | 24 |
| hourly_candles | 176 |
| daily_candles | 176 |
| difference | 0 |

### Сверка отдельной загрузки

Для сверки отдельного запуска откройте в Airflow **XCom** задачи `load_group.get_max_raw_inserted_at`.
В первой строке `return_value` сначала идет `end_ms`, затем `start_ms`.
В первых двух запросах [sql/etl_checks.sql](sql/etl_checks.sql) подставьте эти числа в `fromUnixTimestamp64Milli`.
Для нижней границы используйте `start_ms`, для верхней `end_ms`.
Выполните оба запроса. Для сверки витрин выполните третий запрос за 12 января 2012 года.

Для продолжения укажите число уже отправленных строк в `--skip`, а размер следующей порции в `--limit`.
Например, для следующих 100 строк используйте `--skip 200 --limit 100`.

## Полный прогон датасета

### 1. Получение проекта

```bash
git clone https://github.com/D-ASA-D/BigData.git bigdata-lab8
cd bigdata-lab8
```

### 2. Подготовка каталогов

```bash
mkdir -p data
mkdir -p clickhouse/fs/volumes/clickhouse-node-01/{db,log}
mkdir -p clickhouse/fs/volumes/clickhouse-keeper-01/{clickhouse,log}
mkdir -p kafka/fs/volumes/kafka-data
mkdir -p airflow/{dags,logs,plugins}
mkdir -p airflow/volumes/postgres

find clickhouse/fs/volumes kafka/fs/volumes -type d -exec chmod 775 {} +
chmod 775 airflow/dags airflow/logs airflow/plugins

printf 'AIRFLOW_UID=%s\n' "$(id -u)" > .env
```

### 3. Скачивание датасета

Скачайте пять CSV-файлов из [датасета](https://huggingface.co/datasets/Rogendo/forex-dukas-copy) в `data/`.

```bash
url="https://huggingface.co/datasets/Rogendo/forex-dukas-copy/resolve/3507e5e8e906213e1502d45480f60a1cb0104967/data"
for symbol in EURUSD GBPUSD EURGBP USDJPY XAUUSD; do
  file="${symbol}_15min.csv"
  if [ ! -s "data/$file" ]; then
    curl -fL --retry 3 "$url/$file" -o "data/$file.part" || break
    mv "data/$file.part" "data/$file" || break
  fi
done
```

Количество строк без учета заголовков.

```bash
awk 'FNR > 1 {n++} END {print n}' data/*_15min.csv
```

Должно быть 1 999 191.

### 4. Сборка и запуск стенда


```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  build airflow-init

sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  up -d --no-build

sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  ps -a
```

### 5. Создание топика Kafka

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --if-not-exists \
  --topic forex_stream \
  --partitions 3 \
  --replication-factor 1
```

Выведите параметры созданного топика.

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --describe \
  --topic forex_stream
```

### 6. Создание схемы ClickHouse

Подключитесь к ClickHouse через DBeaver.

| Параметр | Значение |
|---|---|
| Host | `127.0.0.1` |
| Port | `8123` |
| Database | `default` |
| Username | `admin` |
| Password | `admin` |

Для подключения через SSH-туннель используйте порт `18128`.

Выполните все 14 команд из [sql/init.sql](sql/init.sql).

### 7. Создание подключений Airflow

Выполните команды ниже или создайте подключения через интерфейс Airflow по [инструкции в конце README](#дополнительно).

Подключение к ClickHouse.

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T airflow-scheduler airflow connections add click_test \
  --conn-type clickhouse \
  --conn-host clickhouse-single-node \
  --conn-port 8123 \
  --conn-login admin \
  --conn-password admin
```

Подключение к Kafka.

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T airflow-scheduler airflow connections add kafka_default \
  --conn-type kafka \
  --conn-extra '{
    "bootstrap.servers": "kafka:9092",
    "group.id": "airflow_kafka_watcher_group",
    "security.protocol": "PLAINTEXT",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": false
  }'
```

### 8. Запуск DAG

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T airflow-scheduler airflow dags unpause forex_incremental_etl_dag

sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T airflow-scheduler airflow dags unpause forex_kafka_watcher_dag
```

Откройте [Airflow](http://127.0.0.1:8080) или [Airflow через SSH-туннель](http://127.0.0.1:18080).
Логин и пароль `airflow`.

### 9. Отправка сообщений в Kafka

Отправьте в топик `forex_stream` все строки из пяти CSV-файлов без задержки между сообщениями.

```bash
sudo -v && python3 scripts/stream_generator.py --send --all --delay 0
```

### 10. Проверка смещений Kafka

```bash
sudo docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --describe \
  --group clickhouse_forex_group \
  --group airflow_kafka_watcher_group
```

### 11. Проверка баланса записей

Выполните запрос общего баланса.

```sql
SELECT
    (SELECT count() FROM staging.forex_raw) AS raw_rows,
    (SELECT count() FROM storage.forex_clean) AS clean_rows,
    (SELECT count() FROM staging.forex_errors) AS error_rows,
    (SELECT countMerge(candles_state)
     FROM data_marts.forex_hourly_mart) AS hourly_candles,
    (SELECT countMerge(candles_state)
     FROM data_marts.forex_daily_mart) AS daily_candles,
    toInt64(raw_rows) - toInt64(clean_rows)
        - toInt64(error_rows) AS difference;
```

Ожидаемые результаты после одной отправки

| Показатель | Значение |
|---|---:|
| raw_rows | 1 999 191 |
| clean_rows | 1 759 288 |
| error_rows | 239 903 |
| hourly_candles | 1 759 288 |
| daily_candles | 1 759 288 |
| difference | 0 |

### 12. Проверка загруженных инструментов

```sql
SELECT
    symbol,
    count() AS candles,
    uniqExact(event_time) AS unique_candles,
    min(event_time) AS first_candle,
    max(event_time) AS last_candle
FROM storage.forex_clean
GROUP BY symbol
ORDER BY symbol;
```

В результате должны присутствовать все пять инструментов. Для каждого инструмента значения `candles` и `unique_candles` должны совпадать.

### 13. Проверка карантина

```sql
SELECT
    error_reason,
    count() AS err_cnt
FROM staging.forex_errors
GROUP BY error_reason
ORDER BY err_cnt DESC;
```

| Причина ошибки | Ожидаемое количество |
|---|---:|
| negative_volume | 159 936 |
| kafka_json_parse_error | 79 967 |

### 14. Проверка использования индексов

```sql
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
    optimize_use_projections = 0,
    use_skip_indexes = 1;
```

## Дополнительно

<details>
<summary>Настройка подключений через интерфейс Airflow вместо команд шага 7</summary>

Откройте [Airflow](http://127.0.0.1:8080) или [Airflow через SSH-туннель](http://127.0.0.1:18080).
Логин и пароль `airflow`.

В Airflow откройте **Admin / Connections** и добавьте два подключения.

| Поле | ClickHouse | Kafka |
|---|---|---|
| Connection Id | `click_test` | `kafka_default` |
| Connection Type | ClickHouse | Apache Kafka |

Для `click_test` укажите хост `clickhouse-single-node`, порт `8123`, логин и пароль `admin`. Поле **Schema** оставьте пустым.

В **Config Dict** подключения `kafka_default` вставьте настройки Kafka.

```json
{
    "bootstrap.servers": "kafka:9092",
    "group.id": "airflow_kafka_watcher_group",
    "security.protocol": "PLAINTEXT",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": false
}
```

</details>

<details>
<summary>Профилирование исходных CSV отдельно от конвейера</summary>

Выполните `CREATE TABLE` из [sql/data_profiling.sql](sql/data_profiling.sql).
Загрузите пять файлов во вспомогательную таблицу `default.forex_csv_profile`.

```bash
bash scripts/load_profile.sh
```

Выполните запросы из того же файла начиная с блока `Сводные результаты профилирования исходных CSV-файлов`.
Для работы Kafka и ETL эта таблица не нужна.

</details>

В [отчете](REPORT.md) приведены результаты контрольного и полного прогонов, проверка повторного запуска ETL и сравнение производительности запросов.
