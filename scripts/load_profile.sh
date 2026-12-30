#!/bin/bash

set -e -o pipefail

cd "$(dirname "$0")/../data"

url="http://127.0.0.1:8123/"

for file in EURUSD_15min.csv GBPUSD_15min.csv EURGBP_15min.csv USDJPY_15min.csv XAUUSD_15min.csv
do
    echo "========== $file =========="

    sql="SELECT count() FROM default.forex_csv_profile WHERE source_file = '$file'"

    before=$(curl -fsS -u admin:admin \
        --data-binary "$sql" "$url")

    echo "Строк до загрузки: $before"

    if [ "$before" != "0" ]; then
        echo "В таблице уже есть записи данного файла. Загрузка пропущена."
        continue
    fi

    awk '{print (NR == 1 ? "source_file" : FILENAME) "," $0}' "$file" |
    curl --fail-with-body -sS -X POST \
        -u admin:admin \
        -H "Transfer-Encoding: chunked" \
        -T - \
        "${url}?query=INSERT+INTO+default.forex_csv_profile+(source_file,timestamp,open,high,low,close,volume)+FORMAT+CSVWithNames"

    after=$(curl -fsS -u admin:admin \
        --data-binary "$sql" "$url")

    echo "Строк после загрузки: $after"
    echo
done