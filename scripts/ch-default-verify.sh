#!/usr/bin/env bash
# 驗證 ClickHouse default 帳號已收回（不設 networks/ip → operator 預設：::1、127.0.0.1、反解為 CHI pod 的來源），
# 而且仍依賴 default 的路徑都正常。唯讀，只有 4 會開一個暫時 pod（跑完自動刪）測外部連線。
#   1. 兩顆 system.users 裡 default 的允許來源（不應再有 ::/0）
#   2. 跨 replica：在每顆 pod 內以 default 查 clusterAllReplicas → 兩顆都要回應（有 cluster secret 後以 secret 認證）
#   3. 服務帳號寫入照常：最近 3 分鐘 signoz／bi_export 的寫入與失敗數；Distributed 轉送佇列沒有錯誤
#   4. operator_country 字典（CLICKHOUSE 來源、連 localhost 用 default）重新載入成功
#   5. 從一般 pod 用 default 連線應被拒（Code 516／195）
# 用法：bash scripts/ch-default-verify.sh        SKIP_EXTERNAL=yes 可略過 5
set -u
NS=signoz
PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
IMG=${IMG:-clickhouse/clickhouse-server:25.5.6}
ch() { kubectl -n $NS exec "$1" -c clickhouse -- clickhouse-client -q "$2" 2>&1; }
fail=0
ok() { echo "  ✅ $*"; }
ng() { echo "  ❌ $*"; fail=1; }

echo "=== 1. default 的允許來源"
for P in "${PODS[@]}"; do
  r=$(ch "$P" "SELECT toString(host_ip), toString(host_names_regexp) FROM system.users WHERE name = 'default' FORMAT TSV")
  echo "  ${P}：${r}"
  [[ $r == *"::/0"* ]] && ng "${P} 還允許 ::/0（熱載入還沒生效？等 1–2 分鐘重跑）" || ok "${P} 沒有 ::/0"
done

echo; echo "=== 2. 跨 replica（clusterAllReplicas 兩顆都要回應）"
for P in "${PODS[@]}"; do
  r=$(ch "$P" "SELECT arrayStringConcat(arraySort(groupArray(h)), ',') FROM (SELECT hostName() AS h FROM clusterAllReplicas('cluster', system.one))")
  [[ $r == "chi-signoz-cluster-0-0-0,chi-signoz-cluster-0-1-0" ]] && ok "${P} → 兩顆都回應：${r}" || ng "${P} 跨 replica 失敗：$(head -c 200 <<<"$r")"
done

echo; echo "=== 3. 服務帳號寫入（最近 3 分鐘）與 Distributed 轉送佇列"
ch "${PODS[0]}" "SELECT user, count() AS inserts, countIf(exception_code != 0) AS failed, max(event_time) AS last FROM clusterAllReplicas('cluster', system.query_log) WHERE event_time > now() - INTERVAL 3 MINUTE AND type != 'QueryStart' AND query_kind = 'Insert' AND user NOT IN ('default', '') GROUP BY user FORMAT PrettyCompactMonoBlock"
f=$(ch "${PODS[0]}" "SELECT countIf(exception_code != 0) FROM clusterAllReplicas('cluster', system.query_log) WHERE event_time > now() - INTERVAL 3 MINUTE AND type != 'QueryStart' AND query_kind = 'Insert' AND user = 'signoz'")
n=$(ch "${PODS[0]}" "SELECT count() FROM clusterAllReplicas('cluster', system.query_log) WHERE event_time > now() - INTERVAL 3 MINUTE AND type = 'QueryFinish' AND query_kind = 'Insert' AND user = 'signoz'")
[[ $n =~ ^[0-9]+$ && $n -gt 0 && $f == 0 ]] && ok "collector（signoz）持續寫入 ${n} 次、失敗 0" || ng "collector 寫入異常：成功 ${n}、失敗 ${f}"
q=$(ch "${PODS[0]}" "SELECT count() FROM clusterAllReplicas('cluster', system.distribution_queue) WHERE error_count > 0")
[[ $q == 0 ]] && ok "Distributed 轉送佇列沒有錯誤" || { ng "Distributed 轉送佇列有 ${q} 筆錯誤："; ch "${PODS[0]}" "SELECT hostName(), database, table, error_count, substring(last_exception, 1, 150) FROM clusterAllReplicas('cluster', system.distribution_queue) WHERE error_count > 0 FORMAT PrettyCompactMonoBlock"; }

echo; echo "=== 4. operator_country 字典（連 localhost 用 default）"
for P in "${PODS[@]}"; do
  ch "$P" "SYSTEM RELOAD DICTIONARY signoz_traces.operator_country" >/dev/null
  r=$(ch "$P" "SELECT status, element_count, substring(last_exception, 1, 120) FROM system.dictionaries WHERE database = 'signoz_traces' AND name = 'operator_country' FORMAT TSV")
  [[ $r == LOADED* && $(cut -f2 <<<"$r") -gt 0 ]] && ok "${P}：${r}" || ng "${P}：${r}"
done

if [[ ${SKIP_EXTERNAL:-} != yes ]]; then
  echo; echo "=== 5. 從一般 pod 用 default 連線（應被拒）"
  pod=ch-default-test-$(date +%s)
  out=$(kubectl -n $NS run "$pod" --rm -i --restart=Never --quiet --image="$IMG" --command -- \
        clickhouse-client --host clickhouse-signoz --user default -q "SELECT 'reached'" 2>&1)
  code=$(grep -o -E 'Code: [0-9]+' <<<"$out" | head -1)
  if [[ $out == *reached* ]]; then ng "外部 pod 以 default 連得進來（::/0 還在？）"
  elif [[ $code == "Code: 516" || $code == "Code: 195" ]]; then ok "外部 pod 以 default 被拒（${code}）"
  else ng "無法判斷（不是預期的 516／195）：$(head -c 200 <<<"$out")"; fi
  kubectl -n $NS delete pod "$pod" --ignore-not-found >/dev/null 2>&1
fi

echo
# 不印回退指令：舊的 chi-default-net-rollback.json 會把 default 加回 ::/0（這次入侵的根因），任何情況都不該套。
if [[ $fail == 0 ]]; then echo "全部通過"; else echo "有項目失敗，看上面的 ❌（不要把 default 加回 ::/0）"; exit 1; fi
