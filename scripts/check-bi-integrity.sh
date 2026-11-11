#!/usr/bin/env bash
# 唯讀：確認 S3 上給 BI 的 Parquet（bi-export-chart 匯出的 s3://signoz-format-data/traces/）沒有被加料或替換。
#   1. 物件清單：每個物件的最後修改時間與大小。正常的匯出只在 dt 當天 20:00 UTC 起的幾小時內寫入（CronJob 0 20 * * *），
#      不在這個時窗、或路徑不是 dt=YYYY-MM-DD/hour=HH/data.parquet、dt=…/_SUCCESS 的，都標出來。
#   2. 每個小時檔的列數 vs _SUCCESS manifest 記下的列數（換檔多半會對不上）
#   3. 內容核對：Parquet 裡每一列的 (trace_id, span_id) 是否都存在於 ClickHouse 原始的 signoz_index_v3
#      （「多出來、來源沒有的列」= 加料）。來源保留 30 天，bucket 只保留 7 天，所以 bucket 裡的每個檔都比得到。
#      限制：只驗「有沒有多出列」，同一個 span 被改了屬性值驗不出來（當時沒存檔案雜湊）。
# 讀 S3 走 ClickHouse 的 s3()（IRSA 角色，只讀），限 2 執行緒 / 3 GiB。
# 用法：bash scripts/check-bi-integrity.sh                 只做 1、2（幾秒鐘）
#       CONTENT=yes bash scripts/check-bi-integrity.sh     加做 3（每個小時檔約 10–30 秒，7 天全做約 1 小時）
#       DAYS="2026-11-07 2026-11-08" HOURS="00 12 23"      限定日期／小時
set -u
NS=signoz
BASE=${BASE:-https://signoz-format-data.s3.ap-southeast-1.amazonaws.com/traces}
TZ_EXPORT=${TZ_EXPORT:-Asia/Taipei}
EXPORT_UTC_HOUR=${EXPORT_UTC_HOUR:-20}
WINDOW_HOURS=${WINDOW_HOURS:-4}     # 匯出開始後幾小時內寫入都算正常（含重試）
OUT=${OUT:-$HOME/incident-2026-11-07-evidence/bi-integrity-$(date -u +%Y%m%dT%H%M%SZ).txt}
P=${P:-$(kubectl -n $NS get pods -l clickhouse.altinity.com/chi=signoz -o name | sed 's#pod/##' | head -1)}
q() { kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client --max_threads 2 --max_memory_usage 3221225472 \
        --use_hive_partitioning 0 --max_execution_time 1800 -q "$1" 2>&1; }

main() {
echo "=== 1. 物件清單（!! = 不在正常匯出時窗寫入，或路徑不認得）"
q "
SELECT if(NOT ok_path OR NOT in_window, '!!', '') AS flag, key, size, modified, expected_from
FROM (
  SELECT replaceOne(_path, 'signoz-format-data/traces/', '') AS key, formatReadableSize(_size) AS size, _time AS modified,
         match(key, '^dt=[0-9]{4}-[0-9]{2}-[0-9]{2}/(hour=([01][0-9]|2[0-3])/data\\\\.parquet|_SUCCESS)$') AS ok_path,
         toDateTime(concat(extract(key, '^dt=([0-9-]{10})'), ' ${EXPORT_UTC_HOUR}:00:00'), 'UTC') AS expected_from,
         _time >= expected_from AND _time < expected_from + INTERVAL ${WINDOW_HOURS} HOUR AS in_window
  FROM s3('${BASE}/**', 'One'))
ORDER BY key FORMAT PrettyCompactMonoBlock"
echo "（手動補匯 backfill-job 的檔案時間會落在時窗外，對照你自己跑 backfill 的時間）"

days=${DAYS:-$(q "SELECT DISTINCT extract(_path, 'dt=([0-9-]{10})') AS d FROM s3('${BASE}/**', 'One') WHERE d != '' ORDER BY d FORMAT TSV")}
echo; echo "=== 2. 每小時檔的列數 vs _SUCCESS manifest（日期：$(echo $days)）"
for d in $days; do
  q "
SELECT '$d' AS dt, h AS hour, manifest_rows, parquet_rows, if(manifest_rows = parquet_rows, '', '!! 不一致') AS flag
FROM (SELECT arrayJoin(mapKeys(hour_rows)) AS h, hour_rows[h] AS manifest_rows
      FROM s3('${BASE}/dt=$d/_SUCCESS', 'JSONEachRow', 'hour_rows Map(String, UInt64)')) AS m
FULL OUTER JOIN (SELECT extract(_path, 'hour=([0-9]{2})') AS h, count() AS parquet_rows
                 FROM s3('${BASE}/dt=$d/hour=*/data.parquet', 'Parquet', 'span_id String') GROUP BY h) AS p USING (h)
WHERE flag != '' OR h IN ('00', '12', '23')
ORDER BY hour FORMAT PrettyCompactMonoBlock"
done
echo "（只列 00／12／23 三個小時當樣本，加上所有不一致的小時；沒有 _SUCCESS 的日期代表那天匯出沒完成）"

[[ ${CONTENT:-} == yes ]] || { echo; echo "（沒開 CONTENT=yes，略過第 3 段內容核對）"; return; }
echo; echo "=== 3. 內容核對：Parquet 裡有、ClickHouse 原始資料沒有的列（正常：not_in_source = 0）"
hours=${HOURS:-$(seq -w 0 23 | tr '\n' ' ')}
for d in $days; do
  for h in $hours; do
    start="toDateTime('$d $h:00:00', '${TZ_EXPORT}')"
    r=$(q "
SELECT count() AS parquet_rows,
       countIf((trace_id, span_id) NOT IN (
         SELECT toStringCutToZero(trace_id), span_id FROM signoz_traces.signoz_index_v3
         WHERE ts_bucket_start >= toUnixTimestamp($start) - 1800 AND ts_bucket_start < toUnixTimestamp($start + INTERVAL 1 HOUR)
           AND timestamp >= toDateTime64($start, 9) AND timestamp < toDateTime64($start + INTERVAL 1 HOUR, 9))) AS not_in_source
FROM s3('${BASE}/dt=$d/hour=$h/data.parquet', 'Parquet', 'trace_id String, span_id String') FORMAT TSV" | tail -1)
    read -r rows extra <<<"$r"
    if [[ $extra =~ ^[0-9]+$ ]]; then
      [[ $extra == 0 ]] && echo "  dt=$d hour=$h  rows=${rows}  ok" || echo "!! dt=$d hour=$h  rows=${rows}  not_in_source=${extra}"
    else
      echo "?? dt=$d hour=$h  查詢失敗：$(head -c 160 <<<"$r")"
    fi
  done
done
}

umask 077; mkdir -p "$(dirname "$OUT")"
main 2>&1 | tee "$OUT"
echo; echo "完整輸出：$OUT"
