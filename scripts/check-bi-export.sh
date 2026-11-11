#!/usr/bin/env bash
# 唯讀：檢查 BI Parquet 匯出（bi-export-chart）。
#   D=2026-10-21（要檢查的 dt，預設台北昨天）  D1=2026-10-20（對照的 dt，預設 D 的前一天）
#   HOURS="00 06 12 15 18 21 23"（抽查哪些小時檔的內容）
# 讀 S3 走 ClickHouse 的 s3()（IRSA），只讀不寫；限 2 執行緒 / 3 GiB，避免影響線上查詢。
set -u
NS=signoz
BASE=${BASE:-https://signoz-format-data.s3.ap-southeast-1.amazonaws.com/traces}
P=${P:-$(kubectl -n $NS get pods -l clickhouse.altinity.com/chi=signoz -o name | sed 's#pod/##' | head -1)}
CH=${CH:-"kubectl -n $NS exec $P -c clickhouse -- clickhouse-client --max_threads 2 --max_memory_usage 3221225472 --use_hive_partitioning 0"}
HOURS=${HOURS:-"00 06 12 15 18 21 23"}
# src <相對路徑> <格式> [結構]；本機測試時 SRC_MODE=file，改讀 ClickHouse user_files 底下的檔案
src() {
  local args="'$2'"; [[ -n "${3:-}" ]] && args="$args, $3"
  if [[ "${SRC_MODE:-s3}" == file ]]; then echo "file('traces/$1', $args)"; else echo "s3('${BASE}/$1', $args)"; fi
}
q() { $CH -q "$1" 2>&1; }

D=${D:-$(q "SELECT toString(toDate(now(), 'Asia/Taipei') - 1)")}
D1=${D1:-$(q "SELECT toString(toDate('${D}') - 1)")}
echo "檢查 dt=${D}（對照 dt=${D1}）"

if [[ "${SRC_MODE:-s3}" != file ]]; then
  echo; echo "=== 1. 匯出 job 狀態（最近 3 次）"
  JOBS=$(kubectl -n $NS get jobs --sort-by=.metadata.creationTimestamp)
  echo "$JOBS" | head -1; echo "$JOBS" | grep bi-traces-export | tail -3
  J=$(kubectl -n $NS get jobs --sort-by=.metadata.creationTimestamp -o name | grep -i bi-traces-export | tail -1)
  echo "--- ${J} 的 log（完成/失敗/警告與最後幾小時）"
  kubectl -n $NS logs "$J" --tail=200 2>&1 | grep -E "開始匯出|完成|FATAL|WARN|失敗|hour=2[0-3]" | tail -10
fi

MANI="'export_date String, timezone String, total_rows UInt64, hour_rows Map(String, UInt64), exported_at String'"
echo; echo "=== 2. _SUCCESS：總列數與每小時列數（跟對照日比）"
q "SELECT export_date, total_rows, exported_at, length(hour_rows) AS hours,
          arrayMin(mapValues(hour_rows)) AS min_hour_rows, arrayMax(mapValues(hour_rows)) AS max_hour_rows
   FROM $(src "dt=${D}/_SUCCESS" JSONEachRow "${MANI}")
   UNION ALL
   SELECT export_date, total_rows, exported_at, length(hour_rows), arrayMin(mapValues(hour_rows)), arrayMax(mapValues(hour_rows))
   FROM $(src "dt=${D1}/_SUCCESS" JSONEachRow "${MANI}")
   ORDER BY export_date FORMAT PrettyCompactMonoBlock"
echo "   預期：hours = 24；total_rows 跟對照日同量級"

echo; echo "=== 3. Parquet 欄位結構：dt=${D} hour=23 vs dt=${D1} hour=23（BI 最在意的；預期完全相同）"
A=$(q "DESCRIBE $(src "dt=${D}/hour=23/data.parquet" Parquet) FORMAT TSV" | cut -f1,2)
B=$(q "DESCRIBE $(src "dt=${D1}/hour=23/data.parquet" Parquet) FORMAT TSV" | cut -f1,2)
if grep -q "Exception" <<< "$A$B"; then
  echo "❌ 讀取失敗（檔案不存在或沒有權限），無法比對："; grep -m2 "Exception" <<< "$A$B" | cut -c1-220
else
  echo "欄位數：${D}=$(echo "$A" | grep -c .)  ${D1}=$(echo "$B" | grep -c .)"
  if [[ "$A" == "$B" ]]; then echo "✅ 欄位名稱與型別完全相同"; else echo "❌ 有差異（< ${D1}  > ${D}）："; diff <(echo "$B") <(echo "$A"); fi
fi

FUNNEL="('spin','init_to_login','init_to_startable','login_start_to_login_end','game_session','create_url_to_init','login_flow','resource_flow','startable_to_downloaded','init_to_playable')"
echo; echo "=== 4. 內容抽查 dt=${D}（各小時：BI 用的 key 覆蓋率、裝置資訊、已刪 key 的殘留比例）"
# 一個小時檔一條查詢：7 個檔 UNION ALL 一起讀，Map 欄解碼的記憶體會疊加，25.12 上超過 3 GiB 上限（2026-11-11）
printf '   %s\n' "hour	rows	session_pct	operator_pct	stage_pct	spin_seq_pct	device_rows	page_url_pct	spin_interval_pct"
for h in $HOURS; do
q "SELECT '${h}' AS hour,
          count() AS rows,
          round(countIf(mapContains(attributes_string, 'game.session_id')) / rows * 100, 1) AS session_pct,
          round(countIf(mapContains(attributes_string, 'game.operator_id') OR mapContains(attributes_string, 'operator.id')) / rows * 100, 1) AS operator_pct,
          round(countIf(name IN ${FUNNEL} AND mapContains(attributes_string, 'game.stage')) / countIf(name IN ${FUNNEL}) * 100, 1) AS stage_pct,
          round(countIf(name = 'spin' AND mapContains(attributes_number, 'spin.seq')) / countIf(name = 'spin') * 100, 1) AS spin_seq_pct,
          countIf(mapContains(attributes_string, 'device.type')) AS device_rows,
          round(countIf(mapContains(attributes_string, 'page.url')) / rows * 100, 1) AS page_url_pct,
          round(countIf(name = 'spin' AND mapContains(attributes_number, 'spin.interval_ms')) / countIf(name = 'spin') * 100, 1) AS spin_interval_pct
   FROM $(src "dt=${D}/hour=${h}/data.parquet" Parquet) FORMAT TSV" | sed 's/^/   /'
done
echo "   預期：session/operator/stage/spin_seq 每小時都 ≈ 100（BI 在用，不該變）；"
echo "         瘦身後 device_rows 有值、spin_interval_pct = 100、page_url_pct = 0"
