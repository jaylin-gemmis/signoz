#!/usr/bin/env bash
# 唯讀：SigNoz 0.149 硬化項目的線上確認（2026-11-12 原始碼審查後寫的；套用 CRD／values 前後各跑一次比對）。
#   1. signoz_query 這兩天被 ClickHouse 擋掉的查詢（452＝超過 constraint，例如 trace 查詢寫死的 max_memory_usage=10 GB）
#   2. app_ro profile 目前生效的記憶體限制
#   3. signoz-0 容器裡實際在 LISTEN 的埠（6060＝pprof 還開著；8085 在 0.149 沒人聽）
#   4. signoz-0 的 SIGNOZ_* 環境變數「名稱」（不印值），確認沒有開 impersonation／debug log
# 用法：bash scripts/signoz-sec-check.sh        SINCE=2026-11-11（query_log 起始日）
set -u
NS=signoz
CH=chi-signoz-cluster-0-0-0
SINCE=${SINCE:-2026-11-11}
ch() { kubectl -n $NS exec $CH -c clickhouse -- clickhouse-client -q "$1" 2>&1; }

echo "=== 1. signoz_query 被擋的查詢（${SINCE} 起，兩顆 replica 合計）"
ch "SELECT exception_code AS code, count() AS n, min(event_time) AS first, max(event_time) AS last, substring(any(exception), 1, 110) AS sample FROM clusterAllReplicas('cluster', system.query_log) WHERE event_date >= '${SINCE}' AND user = 'signoz_query' AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing') AND exception_code IN (452, 497) GROUP BY code ORDER BY n DESC FORMAT PrettyCompactMonoBlock"

echo; echo "=== 2. app_ro 的記憶體限制（套用後：max_memory_usage max 10000000000、max_memory_usage_for_user 8589934592、max_untracked_memory max 4194304、profiler 類 CONST）"
for P in chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0; do
  echo "  -- ${P}"
  kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client -q "SELECT setting_name, value, min, max, writability FROM system.settings_profile_elements WHERE profile_name = 'app_ro' AND (setting_name LIKE 'max_memory_usage%' OR setting_name = 'max_untracked_memory' OR setting_name LIKE '%profiler%') ORDER BY setting_name FORMAT PrettyCompactMonoBlock" 2>&1
done

echo; echo "=== 3. signoz-0 LISTEN 的埠"
kubectl -n $NS exec signoz-0 -c signoz -- sh -c 'cat /proc/net/tcp /proc/net/tcp6 2>/dev/null' | awk '$4=="0A"{split($2,a,":"); print a[2]}' | sort -u | while read -r h; do printf '%d ' "0x$h"; done
echo "（6060 出現＝pprof 還開著）"

echo; echo "=== 4. signoz-0 的 SIGNOZ_* 環境變數名稱（不印值）"
kubectl -n $NS exec signoz-0 -c signoz -- sh -c 'env | cut -d= -f1 | grep "^SIGNOZ_" | sort'
# grep 沒命中回 1，kubectl 會印「command terminated with exit code 1」，那是正常結果，所以吞掉 stderr
kubectl -n $NS exec signoz-0 -c signoz -- sh -c 'env | grep -qE "^SIGNOZ_IDENTN_IMPERSONATION_ENABLED=true|^SIGNOZ_INSTRUMENTATION_LOGS_LEVEL=debug"' 2>/dev/null \
  && echo "  ❌ 開了 impersonation 或 debug log（debug 會把整份設定含密碼印進 log）" || echo "  ✅ 沒開 impersonation／debug log"
