#!/usr/bin/env bash
# 唯讀：收掉 ClickHouse default 帳號權限之前，盤點「誰在用 default、做了什麼」，作為新帳號權限設計的依據。
#   1. 來源 IP → 目前對應的 pod（同一 IP 可能被不同 pod 輪流用過，以 client_name 輔助判斷）
#   2. 每個來源用到的操作種類、資料庫、表函式、client，依次數排序
#   3. 每個來源寫入（INSERT）與 DDL 的目標表
#   4. 每個來源帶的非預設 settings（新帳號的設定檔要允許這些設定）
# 範圍：最近 DAYS 天（預設 7），排除 11/07 攻擊日；兩顆合併。
set -u
NS=signoz
DAYS=${DAYS:-7}
P=chi-signoz-cluster-0-0-0
ch() { kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client --max_execution_time 600 -q "$1" 2>&1; }
W="event_date >= today() - $DAYS AND event_date != '2026-11-07' AND type = 'QueryFinish' AND user = 'default'"
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT

echo "=== 0. 目前叢集內 pod IP 對照"
kubectl get pods -A -o jsonpath='{range .items[*]}{.status.podIP}{" "}{.metadata.namespace}{"/"}{.metadata.name}{"\n"}{end}' | sort > "$T/ips"
kubectl get nodes -o jsonpath='{range .items[*]}{.status.addresses[0].address}{" node/"}{.metadata.name}{"\n"}{end}' >> "$T/ips"

echo; echo "=== 1. 依來源：次數、client、操作種類、資料庫、表函式"
ch "
SELECT replaceOne(toString(address), '::ffff:', '') AS ip, client_name, count() AS n,
       groupUniqArray(toString(query_kind)) AS kinds,
       arraySort(groupUniqArrayArray(databases)) AS dbs,
       arraySort(groupUniqArrayArray(used_table_functions)) AS funcs,
       min(event_time) AS first, max(event_time) AS last
FROM clusterAllReplicas('cluster', system.query_log) WHERE $W
GROUP BY ip, client_name ORDER BY n DESC FORMAT TSVWithNames" > "$T/src.tsv"
python3 -I - "$T/src.tsv" "$T/ips" <<'PY'
import csv, sys
ips = {}
for line in open(sys.argv[2]):
    p = line.split()
    if len(p) == 2: ips.setdefault(p[0], p[1])
rows = list(csv.DictReader(open(sys.argv[1]), delimiter="\t"))
if not rows or "ip" not in rows[0]:
    print(open(sys.argv[1]).read()[:500]); sys.exit()
for r in rows:
    who = ips.get(r["ip"], "（目前沒有 pod 用這個 IP）" if r["ip"] not in ("::1", "127.0.0.1") else "本機 exec")
    print(f"--- {r['ip']:16} {who}")
    print(f"    client={r['client_name']}  n={r['n']}  {r['first']} ~ {r['last']}")
    print(f"    kinds={r['kinds']}  funcs={r['funcs']}")
    print(f"    dbs={r['dbs']}")
PY

echo; echo "=== 2. 寫入（Insert）與 DDL 的目標：依 client 與操作分組"
ch "
SELECT client_name, toString(query_kind) AS kind, count() AS n,
       arraySort(groupUniqArrayArray(arrayFilter(t -> NOT startsWith(t, 'system.'), tables))) AS tables_touched
FROM clusterAllReplicas('cluster', system.query_log)
WHERE $W AND query_kind NOT IN ('Select', 'Show', 'Describe', 'Exists')
GROUP BY client_name, kind ORDER BY client_name, n DESC FORMAT Vertical"

echo; echo "=== 3. 各 client 帶的非預設 settings（新帳號的設定檔要允許，否則會報 readonly／constraint 錯）"
ch "
SELECT client_name, arraySort(groupUniqArrayArray(mapKeys(Settings))) AS settings_used
FROM clusterAllReplicas('cluster', system.query_log) WHERE $W
GROUP BY client_name FORMAT Vertical"

echo; echo "=== 4. 讀了哪些 system 表（新帳號要 GRANT 的 system 表）"
ch "
SELECT client_name, arraySort(groupUniqArrayArray(arrayFilter(t -> startsWith(t, 'system.'), tables))) AS system_tables
FROM clusterAllReplicas('cluster', system.query_log) WHERE $W
GROUP BY client_name FORMAT Vertical"
