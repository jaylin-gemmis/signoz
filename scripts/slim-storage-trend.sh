#!/usr/bin/env bash
# 唯讀：signoz_index_v3 各日分區的「每列平均大小」，看前端瘦身（2026-10-21 傍晚上線）後是否降一階。
# 資料來自 system.parts_columns（只讀 metadata，S3 上的 part 也不會被讀取）。
#   DAYS=14（看最近幾天的分區）
# 注意：分區是 UTC 日；最新 1–2 天的 part 還沒 merge 完，壓縮率偏差，要看已穩定的日子。
set -u
NS=signoz
DAYS=${DAYS:-14}
P=${P:-$(kubectl -n $NS get pods -l clickhouse.altinity.com/chi=signoz -o name | sed 's#pod/##' | head -1)}
CH=${CH:-"kubectl -n $NS exec $P -c clickhouse -- clickhouse-client"}
DB=${DB:-signoz_traces}

$CH -q "
SELECT partition,
       any(disk) AS disk,
       sum(rows_part) AS rows,
       round(sumIf(bytes, column = 'attributes_string') / sum(rows_part), 1) AS str_b_per_row,
       round(sumIf(bytes, column = 'attributes_number') / sum(rows_part), 1) AS num_b_per_row,
       round(sum(bytes) / sum(rows_part), 1) AS total_b_per_row,
       formatReadableSize(sum(bytes)) AS size
FROM (
  SELECT partition, column, disk_name AS disk, column_data_compressed_bytes AS bytes,
         if(column = 'timestamp', rows, 0) AS rows_part
  FROM system.parts_columns
  WHERE database = '${DB}' AND table = 'signoz_index_v3' AND active
    AND toDate(partition) >= today() - ${DAYS}
)
GROUP BY partition ORDER BY partition
FORMAT PrettyCompactMonoBlock"
echo "預期：2026-10-22 起 num_b_per_row 明顯下降（時間欄位拿掉），str_b_per_row 小降；"
echo "      2026-10-21 是混合日；最新 1–2 天 part 還在 merge，數字偏大是正常的"
