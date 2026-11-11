#!/usr/bin/env bash
# 唯讀：ClickHouse 升級前盤點（2026-10 為 25.5 → 25.12 寫的，之後每次升版可重用）。不改任何東西。
# 輸出請存檔（| tee precheck-<日期>.txt），升級後要拿來對照（BI Parquet schema、index_v3 欄位大小）。
set -u
NS=signoz
P=${P:-$(kubectl -n $NS get pods -l clickhouse.altinity.com/chi=signoz -o name | sed 's#pod/##' | head -1)}
q() { echo "--- $1"; kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client -q "$2" 2>&1; }

echo "=== operator / zookeeper / clickhouse 映像"
kubectl get deploy -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name}{"\t"}{.spec.template.spec.containers[*].image}{"\n"}{end}' | grep -i clickhouse-operator
kubectl -n $NS get sts -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.template.spec.containers[*].image}{"\n"}{end}'
echo "查詢用 pod: $P"

q "版本" "SELECT version()"

q "25.11 起移除的型別/引擎（必須 0 列，否則 25.12 起不來）" \
  "SELECT database, table, name, type FROM system.columns WHERE type LIKE '%Object(%'
   UNION ALL SELECT database, name, engine, '' FROM system.tables WHERE engine IN ('LiveView','WindowView')"

q "index_v3 的 Enum 欄（25.8 起 Parquet 對 Enum 改寫法；BI 有匯出的話要釘設定）" \
  "SELECT name, type FROM system.columns WHERE database='signoz_traces' AND table='signoz_index_v3' AND type LIKE '%Enum%'"

q "未完成的 mutation（升級前要是 0）" \
  "SELECT database, table, count() FROM system.mutations WHERE NOT is_done GROUP BY database, table"

q "replication queue（升級前要很小、沒有卡住的）" \
  "SELECT database, table, count() AS n, max(num_tries) AS max_tries FROM system.replication_queue GROUP BY database, table"

q "disk 空間" \
  "SELECT name, formatReadableSize(free_space) AS free, formatReadableSize(total_space) AS total FROM system.disks"

q "index_v3 各 disk 大小" \
  "SELECT disk_name, formatReadableSize(sum(bytes_on_disk)) AS size, sum(rows) AS rows FROM system.parts
   WHERE active AND database='signoz_traces' AND table='signoz_index_v3' GROUP BY disk_name"

q "index_v3 欄位壓縮後大小前 12" \
  "SELECT name, formatReadableSize(sum(data_compressed_bytes)) AS compressed,
          round(sum(data_compressed_bytes) * 100 / (SELECT sum(data_compressed_bytes) FROM system.columns
                WHERE database='signoz_traces' AND table='signoz_index_v3'), 1) AS pct
   FROM system.columns WHERE database='signoz_traces' AND table='signoz_index_v3'
   GROUP BY name ORDER BY sum(data_compressed_bytes) DESC LIMIT 12"

q "目前相關設定值（compatibility 在 pin 之後應為 25.5）" \
  "SELECT name, value, changed FROM system.settings
   WHERE name IN ('compatibility','enable_json_type','use_hive_partitioning','output_format_json_quote_64bit_integers')"

q "MergeTree part 格式設定（25.12 + pin 時應維持 25.5 的值：single_stream / basic / v2 / map / 0）" \
  "SELECT name, value FROM system.merge_tree_settings
   WHERE name IN ('string_serialization_version','serialization_info_version','object_serialization_version',
                  'object_shared_data_serialization_version','dynamic_serialization_version','escape_variant_subcolumn_filenames')"

D=$(kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client -q "SELECT toString(toDate(now(),'Asia/Taipei') - 1)")
q "BI Parquet schema 快照 dt=$D hour=00（升級後同一支 query 再跑一次比對）" \
  "DESCRIBE s3('https://signoz-format-data.s3.ap-southeast-1.amazonaws.com/traces/dt=$D/hour=00/data.parquet', 'Parquet')
   SETTINGS use_hive_partitioning = 0"
