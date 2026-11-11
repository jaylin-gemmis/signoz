#!/usr/bin/env bash
# 唯讀：ClickHouse 升版前的本機相容性測試素材匯出（25.5 → 25.12 寫的，之後每次升版可重用；測試本身見 run.sh）。
#   1. schema：signoz_traces、signoz_logs 所有表／MV／字典的 create_table_query（不含資料）
#   2. operators 字典目前的內容（本機連不到 dal-prod，改成用這份資料建同名字典）
#   3. 抽樣資料：
#        signoz_index_v3：FROM 起 HOURS 小時，依 game.session_id 雜湊 1/SAMPLE 抽（保留完整 session，funnel／MV 才算得出有意義的值；
#          無 session 的 span 依 trace_id 抽）
#        logs_v2：同一時段逐筆雜湊 1/LOG_SAMPLE 抽（log 量小，只用來驗查詢能跑、結果一致）
#   4. SigNoz 實際送出的 SELECT 形狀：兩顆 replica 的 query_log 最近 QLOG_DAYS 天，每種 normalizedQueryHash 取一筆
#      （SigNoz 與 collector 都是 clickhouse-go；collector 只寫入，所以只取 Select 就是 SigNoz）
# 每份資料都核對「伺服器筆數 = 本機讀回筆數」且不為 0（防 kubectl exec 截斷），不一致重試 3 次，仍失敗就非 0 結束。
# 輸出：$OUT（預設 ~/ch-compat-data，權限 700；含真實 trace／log，測完請刪）
# 用法：FROM='2026-11-09 12:00:00' HOURS=2 bash scripts/ch-compat/export.sh
#       全部用環境變數帶：FROM（UTC，預設昨天 12:00）HOURS=2 SAMPLE=20 LOG_SAMPLE=50 QLOG_DAYS=7 OUT=~/ch-compat-data
set -u
[[ $# -eq 0 ]] || { echo "不吃位置參數，請用環境變數：FROM='YYYY-MM-DD HH:00:00' HOURS=2 bash $0"; exit 2; }
export KUBECTL_REMOTE_COMMAND_WEBSOCKETS=false
NS=signoz
P=chi-signoz-cluster-0-0-0
HOURS=${HOURS:-2}
SAMPLE=${SAMPLE:-20}
LOG_SAMPLE=${LOG_SAMPLE:-50}
QLOG_DAYS=${QLOG_DAYS:-7}
OUT=${OUT:-$HOME/ch-compat-data}
IMG=clickhouse/clickhouse-server:25.5.6
# max_memory_usage：匯出查詢超量時砍自己，不拖累線上查詢
ch() { kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client --max_execution_time 600 --max_memory_usage 4000000000 -q "$1"; }
dump() { kubectl -n $NS exec "$P" -c clickhouse -- sh -c 'clickhouse-client --max_execution_time 1800 --max_threads 2 --max_memory_usage 4000000000 -q "$1" | gzip -1 -c' sh "$1"; }
local_count() { docker run --rm -v "$OUT":/d:ro --entrypoint clickhouse $IMG local -q "SELECT count() FROM file('/d/$1', Native)" 2>/dev/null; }
jsonl_count() { python3 -c 'import json,sys; print(sum(1 for l in open(sys.argv[1]) if json.loads(l)))' "$1" 2>/dev/null; }

echo "kubectl context：$(kubectl config current-context)（應為 SigNoz 所在的 sre-cluster）"
docker image inspect $IMG >/dev/null 2>&1 || docker pull -q $IMG >/dev/null || { echo "本機 docker 拉不到 ${IMG}，無法驗證，中止"; exit 1; }
umask 077; mkdir -p "$OUT"; chmod 700 "$OUT"
FROM=${FROM:-$(ch "SELECT toString(toStartOfDay(now() - INTERVAL 1 DAY) + INTERVAL 12 HOUR)")}
[[ $FROM =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}\ [0-9]{2}:[0-9]{2}:[0-9]{2}$ ]] || { echo "FROM 格式不對：${FROM}"; exit 2; }
TO="toDateTime('$FROM') + INTERVAL $HOURS HOUR"
fail=0
: > "$OUT/MANIFEST.tsv"

# fetch <檔名> <說明> <伺服器筆數 SQL> <匯出指令（stdout 為檔案內容）> <本機計數函式>
fetch() {
  local f=$1 label=$2 count_sql=$3 cmd=$4 counter=$5 srv loc try
  for try in 1 2 3; do
    srv=$(ch "$count_sql") || { echo "  ${label} 數筆數失敗"; continue; }
    [[ $srv =~ ^[0-9]+$ && $srv -gt 0 ]] || { echo "  ${label} 伺服器筆數為 ${srv:-空}，這個時段沒有資料？"; break; }
    eval "$cmd" > "$OUT/$f"
    loc=$($counter "$OUT/$f")
    if [[ $loc == "$srv" ]]; then
      echo "  ${label}：$srv 筆，$(du -h "$OUT/$f" | cut -f1)，讀回一致"
      printf '%s\t%s\t%s\n' "$f" "$srv" "$(shasum -a 256 "$OUT/$f" | cut -d' ' -f1)" >> "$OUT/MANIFEST.tsv"
      return
    fi
    echo "  ${label} 第 $try 次不一致（伺服器 ${srv}／讀回 ${loc:-讀不出來}）"
  done
  rm -f "$OUT/$f"; fail=1
}
native_count() { local_count "$(basename "$1")"; }

echo "=== 1. schema"
SCHEMA_WHERE="database IN ('signoz_traces', 'signoz_logs')"
fetch schema.jsonl "schema" "SELECT count() FROM system.tables WHERE $SCHEMA_WHERE" \
  'ch "SELECT database, name, engine, create_table_query FROM system.tables WHERE $SCHEMA_WHERE ORDER BY database, name FORMAT JSONEachRow"' jsonl_count

echo "=== 2. operators 字典內容"
fetch operators.native "operators" "SELECT count() FROM signoz_traces.operators" \
  'ch "SELECT * FROM signoz_traces.operators FORMAT Native"' native_count

echo "=== 3. 抽樣資料（$FROM UTC 起 $HOURS 小時）"
TS_WHERE="ts_bucket_start >= toUnixTimestamp(toDateTime('$FROM')) - 1800 AND ts_bucket_start < toUnixTimestamp($TO)
  AND timestamp >= toDateTime64(toDateTime('$FROM'), 9) AND timestamp < toDateTime64($TO, 9)
  AND if(attributes_string['game.session_id'] != '', cityHash64(attributes_string['game.session_id']), cityHash64(trace_id)) % $SAMPLE = 0"
fetch traces.native.gz "signoz_index_v3" "SELECT count() FROM signoz_traces.signoz_index_v3 WHERE $TS_WHERE" \
  'dump "SELECT * FROM signoz_traces.signoz_index_v3 WHERE $TS_WHERE FORMAT Native"' native_count
LOG_WHERE="ts_bucket_start >= toUnixTimestamp(toDateTime('$FROM')) - 1800 AND ts_bucket_start < toUnixTimestamp($TO)
  AND timestamp >= toUnixTimestamp64Nano(toDateTime64(toDateTime('$FROM'), 9)) AND timestamp < toUnixTimestamp64Nano(toDateTime64($TO, 9))
  AND cityHash64(trace_id, id) % $LOG_SAMPLE = 0"
fetch logs.native.gz "logs_v2" "SELECT count() FROM signoz_logs.logs_v2 WHERE $LOG_WHERE" \
  'dump "SELECT * FROM signoz_logs.logs_v2 WHERE $LOG_WHERE FORMAT Native"' native_count

echo "=== 4. SigNoz 實際送出的查詢形狀（最近 $QLOG_DAYS 天）"
# 上界固定在開始時間：數筆數與匯出之間有新查詢進來也不會不一致。
# 排除：含 step1 的查詢（trace funnel，0.127 的 SQLi 入口，11/07 攻擊者的錯誤外帶查詢全是這個形狀，我們沒在用 funnel）、
#       用到任何 table function 的查詢（SigNoz 本身不用；url／s3／remote 之類是外連）、碰到 signoz_*／system 以外資料庫的查詢。
QLOG_END=$(ch "SELECT toString(now())") || { echo "  取不到伺服器時間"; exit 1; }
QLOG_WHERE="event_date >= today() - $QLOG_DAYS AND event_time < '$QLOG_END' AND type = 'QueryFinish' AND is_initial_query
  AND query_kind = 'Select' AND client_name LIKE 'clickhouse-go%' AND positionCaseInsensitive(query, 'step1') = 0
  AND empty(used_table_functions) AND arrayAll(d -> startsWith(d, 'signoz_') OR d = 'system', databases)"
fetch queries.native.gz "查詢形狀" "SELECT uniqExact(normalizedQueryHash(query)) FROM clusterAllReplicas('cluster', system.query_log) WHERE $QLOG_WHERE" \
  'dump "SELECT any(query) AS sql FROM clusterAllReplicas('"'cluster'"', system.query_log) WHERE $QLOG_WHERE GROUP BY normalizedQueryHash(query) FORMAT Native"' native_count

echo
printf 'from\t%s\nhours\t%s\nsample\t%s\nlog_sample\t%s\n' "$FROM" "$HOURS" "$SAMPLE" "$LOG_SAMPLE" > "$OUT/PARAMS.tsv"
ls -la "$OUT"
echo "dashboard JSON 另外放到 $OUT/dash/（signoz/dashboards/dashboard-api.sh get <uuid> $OUT/dash/<名稱>.json）"
[[ $fail == 0 ]] && echo "完成：${OUT}（含真實資料，測完請刪）" || { echo "有項目失敗，看上面訊息"; exit 1; }
