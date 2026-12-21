#!/usr/bin/env bash
# ClickHouse 第二階段（cluster secret ＋ 移除內建 default cluster ＋ signoz REMOTE／profile app／CREATE DATABASE 限縮）驗證。
#
# 上線順序（每步驗證通過才做下一步；不要整檔 kubectl apply CRD，users 熱載入比滾動重啟快）：
#   1. bash scripts/ch-cluster-secret.sh                                         建 k8s Secret（CHI 引用前一定要先有）
#   2a. kubectl -n signoz patch chi signoz --type=json --patch-file ~/chi-phase2a-secret.json   滾動重啟兩顆
#       兩顆都重啟完 → PHASE=a bash scripts/ch-phase2-verify.sh
#   2b. kubectl -n signoz patch chi signoz --type=merge --patch-file ~/chi-phase2b-app.json     熱載入
#       → bash scripts/ch-phase2-verify.sh
#   2c. kubectl -n signoz patch chi signoz --type=merge --patch-file ~/chi-phase2c-app-ro.json  只讀 profile app_ro（熱載入）
#       ONLY="signoz_query" bash scripts/ch-app-users.sh → 無誤後加 CONFIRM=yes   建 SigNoz query-service 的只讀帳號＋驗證
#   3. helm 啟用 migrator（telemetryStoreMigrator.enabled: true）＋ query-service 改用 signoz_query（signoz.env），同一次 helm upgrade
# 回退順序（反過來；先拿掉 2a 而 2b 還在 = REMOTE 在、secret 不在 → 借權的洞打開）：
#   1. 同一次 helm upgrade：停 migrator（enabled: false）＋拿掉 signoz.env 的 zz_clickhouse_query_password 與 DSN 覆寫
#      （query-service 改回 signoz）；SigNoz 有 replica 時等它滾動完成，確認已不用 signoz_query 再往下
#   2. ~/chi-phase2c-rollback.json（merge；app_ro 與 signoz_query 一起拿掉，不要分開做——帳號引用不存在的 profile 會讓整份 users 設定載入失敗）
#   3. ~/chi-phase2b-rollback.json（merge）→ 4. ~/chi-phase2a-rollback.json（json，滾動重啟）
#
# PHASE=a（2a 之後）每顆：secret 已注入、設定檔引用它、跨 replica 查詢實際走 secret 認證（另一顆 query_log 的 interface＝7
#   TCP_INTERSERVER；沒 secret 時是 1 TCP）、內建 default cluster 已移除、沒有 Replicated 資料庫。
# PHASE=b（預設，2b 之後）另外以服務帳號實際登入：
#   signoz profile app；clusterAllReplicas 兩顆都回；migrator 的 ON CLUSTER 建表／Distributed／ALTER 可用；
#   對 system.clusters 的「每一個」cluster 建 Distributed 指向 system.users、強制走另一顆 → 都要 497（借不到 default）；
#   建新資料庫（Replicated）要 497；remote() 連 default 要 491；web 型自訂 disk 要 452／491；bi_export 登入、profile app。
#   ⚠️ s3 型自訂 disk 擋不住（建立時就先連線），不在這裡測；靠 query-service 改用只讀帳號（見 CRD 帳號說明）。
#   測試只在暫時資料庫 signoz_phase2_check（default 以 ON CLUSTER 建、刪；開始前與離開時都清，清不掉算失敗）。
# 最後跑 ch-default-verify.sh 1–4（default 來源、跨 replica、collector 寫入與 Distributed 佇列、operator_country 字典）。
# 密碼從 k8s Secret 經 stdin 進 pod 的環境變數，不出現在指令列；cluster secret 只量長度、不印值。
set -u
NS=signoz
PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
PHASE=${PHASE:-b}
HERE=$(cd "$(dirname "$0")" && pwd)
DB=signoz_phase2_check
BOTH="chi-signoz-cluster-0-0-0,chi-signoz-cluster-0-1-0"
fail=0
ok() { echo "  ✅ $*"; }
ng() { echo "  ❌ $*"; fail=1; }

local_ch() { kubectl -n $NS exec "$1" -c clickhouse -- clickhouse-client -q "$2" 2>&1; }
as() {  # as <帳號> <pod> <查詢>：輸出查詢結果或錯誤訊息
  ( set -o pipefail
    kubectl -n $NS get secret "clickhouse-${1//_/-}" -o jsonpath='{.data.password}' | base64 -d \
      | kubectl -n $NS exec -i "$2" -c clickhouse -- sh -c 'IFS= read -r CLICKHOUSE_PASSWORD; export CLICKHOUSE_PASSWORD; clickhouse-client --user "$1" -q "$2" 2>&1' sh "$1" "$3" 2>&1 )
}
code() { grep -oE 'Code: [0-9]+' <<<"$1" | head -1 | grep -oE '[0-9]+'; }
short() { tr '\n' ' ' <<<"$1" | head -c 200; }

REPL_DB=signoz_phase2_repl   # 「建新資料庫要被拒」的測試名；萬一建成功也要清
drop_db() {  # 測試資料庫用 default 刪（signoz 沒有 DROP DATABASE）。兩顆都不存在就不下 ON CLUSTER（避免逾時留在 DDL 佇列、之後誤刪）
  local P r bad=0 n=0
  for P in "${PODS[@]}"; do r=$(local_ch "$P" "SELECT count() FROM system.databases WHERE name = '$DB'"); [[ $r == 0 ]] || n=1; done
  [[ $n == 1 ]] && local_ch "${PODS[0]}" "DROP DATABASE IF EXISTS $DB ON CLUSTER cluster SYNC FORMAT Null" >/dev/null
  for P in "${PODS[@]}"; do
    r=$(local_ch "$P" "DROP DATABASE IF EXISTS $DB SYNC; DROP DATABASE IF EXISTS $REPL_DB SYNC")
    [[ -z $r ]] || { echo "  ❌ ${P} 刪除測試資料庫 ${DB}／${REPL_DB} 失敗，請手動刪：$(short "$r")"; bad=1; }
  done
  return $bad
}
CLEANED=0
on_exit() { local rc=$?; if [[ $PHASE != a && $CLEANED == 0 ]]; then drop_db || rc=1; fi; exit $rc; }

# ---------- 每顆：secret 與 cluster ----------
for i in 0 1; do
  P=${PODS[$i]}; O=${PODS[$((1 - i))]}
  echo; echo "=== ${P}"
  n=$(kubectl -n $NS exec "$P" -c clickhouse -- sh -c 'printf %s "${CLICKHOUSE_INTERNODE_CLUSTER_SECRET:-}" | wc -c' | tr -d ' ')
  [[ $n == 48 ]] && ok "cluster secret 已注入（長度 48）" || ng "cluster secret 長度 ${n:-?}（應為 48；這顆還沒重啟？）"
  f=$(kubectl -n $NS exec "$P" -c clickhouse -- sh -c 'grep -l "from_env=\"CLICKHOUSE_INTERNODE_CLUSTER_SECRET\"" /etc/clickhouse-server/config.d/*.xml 2>/dev/null | wc -l' | tr -d ' ')
  [[ $f -ge 1 ]] && ok "remote_servers 設定引用 secret" || ng "remote_servers 設定沒有引用 secret（operator 還沒套上？）"
  r=$(local_ch "$P" "SELECT arrayStringConcat(arraySort(groupUniqArray(cluster)), ',') FROM system.clusters")
  [[ ,$r, != *,default,* ]] && ok "cluster：${r}（內建 default 已移除）" || ng "內建 default cluster 還在：${r}"
  r=$(local_ch "$P" "SELECT arrayStringConcat(arrayFilter(d -> NOT has(groupArray(name), d), ['signoz_traces','signoz_metrics','signoz_logs','signoz_metadata','signoz_analytics','signoz_meter']), ',') FROM system.databases")
  [[ -z $r ]] && ok "migrator 管理的 6 個資料庫都存在" || ng "缺資料庫：${r}（signoz 有這些名稱的 CREATE DATABASE，缺的話可被建成 Replicated 庫借 default；先用 default ON CLUSTER 預建）"
  r=$(local_ch "$P" "SELECT arrayStringConcat(groupArray(name), ',') FROM system.databases WHERE engine = 'Replicated'")
  [[ -z $r ]] && ok "沒有 Replicated 資料庫" || ng "有 Replicated 資料庫（其 cluster 沒有 secret，可借 default）：${r}"
  r=$(local_ch "$P" "SELECT arrayStringConcat(arraySort(groupArray(hostName())), ',') FROM clusterAllReplicas('cluster', system.one)")
  [[ $r == "$BOTH" ]] && ok "default 跨 replica 正常" || ng "跨 replica 失敗：$(short "$r")"
  qid=phase2-$(date +%s)-$RANDOM
  kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client --query_id "$qid" -q "SELECT count() FROM clusterAllReplicas('cluster', system.one) SETTINGS prefer_localhost_replica = 0" >/dev/null 2>&1
  local_ch "$O" "SYSTEM FLUSH LOGS" >/dev/null
  r=$(local_ch "$O" "SELECT arrayStringConcat(groupUniqArray(toString(interface)), ',') FROM system.query_log WHERE initial_query_id = '$qid' AND NOT is_initial_query AND type = 'QueryFinish'")
  [[ $r == 7 ]] && ok "轉送到 ${O} 的查詢走 cluster secret 認證（interface 7）" || ng "轉送到 ${O} 的查詢 interface=${r:-（查不到）}，應為 7（1＝一般 TCP，secret 沒生效）"
done

if [[ $PHASE != a ]]; then
  drop_db || fail=1   # 先清上次可能留下的
  trap on_exit EXIT
  trap 'exit 130' INT TERM HUP   # 中斷也走 EXIT 清理
  echo; echo "=== migrator 的 ON CLUSTER 操作（signoz）"
  r=$(local_ch "${PODS[0]}" "CREATE DATABASE $DB ON CLUSTER cluster FORMAT Null")
  if [[ -n $r ]]; then ng "default 建測試資料庫失敗：$(short "$r")"
  else
    r=$(as signoz "${PODS[0]}" "CREATE TABLE $DB.t ON CLUSTER cluster (x UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY x FORMAT Null")
    [[ -z $r ]] && ok "ON CLUSTER 建 ReplicatedMergeTree" || ng "ON CLUSTER 建表：$(short "$r")"
    r=$(as signoz "${PODS[0]}" "CREATE TABLE $DB.dt ON CLUSTER cluster AS $DB.t ENGINE = Distributed('cluster', '$DB', 't') FORMAT Null")
    [[ -z $r ]] && ok "ON CLUSTER 建 Distributed（需要 REMOTE）" || ng "ON CLUSTER 建 Distributed：$(short "$r")"
    r=$(as signoz "${PODS[0]}" "ALTER TABLE $DB.t ON CLUSTER cluster ADD COLUMN y String FORMAT Null")
    [[ -z $r ]] && ok "ON CLUSTER ALTER" || ng "ON CLUSTER ALTER：$(short "$r")"
  fi
  for P in "${PODS[@]}"; do
    [[ $P == *-1-0 ]] && k=1 || k=0   # 測試表名用的 replica 編號
    OTHER="load_balancing = 'first_or_random', load_balancing_first_offset = $((1 - k))"   # 強制選另一顆（cluster 內 replica 順序 0-0-0、0-1-0）
    echo; echo "=== ${P}：服務帳號"
    r=$(as signoz "$P" "SELECT has(currentProfiles(), 'app')")
    [[ $r == 1 ]] && ok "signoz profile 含 app" || ng "signoz profile 沒有 app：$(short "$r")"
    r=$(as signoz "$P" "SELECT arrayStringConcat(arraySort(groupArray(hostName())), ',') FROM clusterAllReplicas('cluster', system.one) SETTINGS prefer_localhost_replica = 0")
    [[ $r == "$BOTH" ]] && ok "signoz clusterAllReplicas 兩顆都回" || ng "signoz clusterAllReplicas：$(short "$r")"
    r=$(as signoz "$P" "SELECT count() FROM clusterAllReplicas('cluster', signoz_traces.schema_migrations_v2)")
    [[ $r =~ ^[0-9]+$ && $r -gt 0 ]] && ok "signoz 讀得到各 replica 的 schema_migrations（${r} 列）" || ng "讀 schema_migrations：$(short "$r")"
    # 借權：對每一個 cluster 建 Distributed 指向 system.users，強制走另一顆；任何一個讀得到就是洞
    cl=$(local_ch "$P" "SELECT DISTINCT cluster FROM system.clusters ORDER BY cluster")
    grep -qvE '^[A-Za-z0-9_.-]+$' <<<"$cl" && { ng "讀 cluster 清單失敗：$(short "$cl")"; cl=""; }
    for c in $cl; do
      t="leak_$(tr -c 'A-Za-z0-9_\n' _ <<<"$c")_${k}"
      r=$(as signoz "$P" "CREATE TABLE $DB.\`$t\` (name String) ENGINE = Distributed('$c', 'system', 'users')")
      if [[ -n $r ]]; then ng "cluster ${c}：建 Distributed 失敗（REMOTE 沒生效？）：$(short "$r")"; continue; fi
      r=$(as signoz "$P" "SELECT groupArray(name) FROM $DB.\`$t\` SETTINGS prefer_localhost_replica = 0, $OTHER")
      [[ $(code "$r") == 497 ]] && ok "cluster ${c}：借 default 讀 system.users 被拒（497）" || ng "⚠️ cluster ${c}：借權沒被擋住：$(short "$r")"
    done
    r=$(as signoz "$P" "CREATE DATABASE $REPL_DB ENGINE = Replicated('/clickhouse/phase2_check', 's1', 'r1')")
    [[ $(code "$r") == 497 ]] && ok "signoz 建不了新資料庫（497）" || { ng "signoz 建得了新資料庫：$(short "$r")"; local_ch "$P" "DROP DATABASE IF EXISTS $REPL_DB SYNC" >/dev/null; }
    r=$(as signoz "$P" "SELECT * FROM remote('127.0.0.1:9000', system.one, 'default', '')")
    [[ $(code "$r") == 491 ]] && ok "remote() 連 default 被白名單擋（491）" || ng "remote()：$(short "$r")"
    # endpoint 指到不存在的埠：萬一沒擋住也不會真的打到東西
    r=$(as signoz "$P" "CREATE TABLE $DB.d_${k} (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = 'web', endpoint = 'http://127.0.0.1:1/')")
    case $(code "$r") in 452) ok "web 型自訂 disk 被 constraint 擋（452）" ;; 491) ok "web 型自訂 disk 被連線白名單擋（491）" ;; *) ng "web 型自訂 disk 沒被擋：$(short "$r")" ;; esac
    r=$(as bi_export "$P" "SELECT has(enabledProfiles(), 'app')")
    [[ $r == 1 ]] && ok "bi_export 登入、profile 含 app（直接或繼承，例如新 cluster 的 app_bi）" || ng "bi_export：$(short "$r")"
  done
fi

if [[ $PHASE != a ]]; then
  echo; echo "=== 清除測試資料庫"
  drop_db && ok "已清除 ${DB}／${REPL_DB}" || fail=1
  CLEANED=1
fi

echo; echo "=== 連線、寫入、字典（ch-default-verify.sh 1–4）"
SKIP_EXTERNAL=yes bash "$HERE/ch-default-verify.sh" || fail=1

echo
if [[ $fail == 0 ]]; then echo "全部通過"
else echo "有項目失敗，看上面的 ❌。回退順序見本檔開頭（先停 migrator → 回退 2b → 回退 2a）"; exit 1; fi
