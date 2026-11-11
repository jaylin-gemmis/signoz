#!/usr/bin/env bash
# ClickHouse 對外連線允許名單（CRD/clickhouse.yaml 的 remote_url_allow_hosts）上線前／後檢查。輸出只有主機名稱，不印帳密。
#   預設（上線前，唯讀）：
#     0. DETACH 中的物件與其引擎/字典來源：名單生效後，連名單外主機的 URL/MySQL/MongoDB… 表會 ATTACH 不回來（491），
#        也就沒辦法 ATTACH 再 DROP；這類要在套用名單前清掉。Kafka/MV/Executable 與字典不受影響。
#     1. 字典的來源類型與主機
#     2. 會連外部的表引擎、資料庫引擎與目標主機（含攻擊者留下的）
#     3. 近 N 天 query_log 裡用到的外部表函式與目標主機
#   名單只擋「之後才建立/載入」的連線：已載入的字典定期更新、已掛上的 MySQL/PostgreSQL/MongoDB/Redis 表照樣連得出去，
#   所以 0~2 列出的可疑物件一律 DROP（不要只 DETACH）。
#   VERIFY=yes（套用後）：兩顆都確認名單已熱載入、沒被重啟、名單外被擋、BI 的 s3() 能讀、signoz_traces 字典正常。
#     會對 signoz_traces.operators 做一次 SYSTEM RELOAD DICTIONARY（等同提早一次每日更新；失敗時保留舊資料）。
# 用法：bash scripts/ch-allowlist-check.sh                DAYS=14 可調查詢天數
#       VERIFY=yes bash scripts/ch-allowlist-check.sh     MIN_UPTIME=1800（秒）低於這個值視為被重啟
set -u
NS=signoz
PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
DAYS=${DAYS:-14}
MIN_UPTIME=${MIN_UPTIME:-1800}
BI_BASE=${BI_BASE:-https://signoz-format-data.s3.ap-southeast-1.amazonaws.com/traces}
ch() { local pod=$1; shift; kubectl -n $NS exec "$pod" -c clickhouse -- clickhouse-client --max_execution_time 300 "$@"; }
# 從一段 SQL 只取出目標主機：網址（略過 user:pass@）、HOST 'x' [PORT n]、'host:port'、kafka_broker_list
HOSTS_EXPR="arrayStringConcat(arrayDistinct(arrayConcat(
  extractAll(X, '(?i)[a-z0-9+]+://(?:[^@/\\\\s'']*@)?([A-Za-z0-9.-]+(?::[0-9]+)?)'),
  extractAll(X, '(?i)HOST\\\\s+''([^'']+)'''),
  extractAll(X, '''([A-Za-z0-9.-]+:[0-9]{2,5})'''),
  extractAll(X, '(?i)kafka_broker_list\\\\s*=\\\\s*''([^'']+)'''))), ',')"
hosts_of() { echo "${HOSTS_EXPR//X/$1}"; }

if [[ ${VERIFY:-} == yes ]]; then
  fail=0
  d=$(date -u -v-1d +%F 2>/dev/null || date -u -d yesterday +%F)
  for pod in "${PODS[@]}"; do
    echo "=== $pod"
    f=/etc/clickhouse-server/config.d/remote_url_allow_hosts_no_restart.xml
    kubectl -n $NS exec "$pod" -c clickhouse -- test -f "$f" && echo "設定檔已掛進 pod：$f" || echo "pod 裡找不到 ${f}（configmap 可能還沒同步，等 1~2 分鐘再跑）"
    up=$(ch "$pod" -q "SELECT uptime()")
    if [[ $up =~ ^[0-9]+$ && $up -ge $MIN_UPTIME ]]; then echo "uptime ${up} 秒：沒被重啟"
    else echo "uptime ${up} 秒 < ${MIN_UPTIME}：疑似剛重啟過，檢查 DETACH 物件有沒有被掛回"; fail=1; fi
    r=$(ch "$pod" -q "SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT+1', 'TSV', 'x String')" 2>&1 | grep -o -E 'Code: [0-9]+' | head -1)
    echo "名單外 url() 應被擋：${r:-沒被擋}（應為 Code: 491）"; [[ $r == 'Code: 491' ]] || fail=1
    r=$(ch "$pod" -q "SELECT count() FROM s3('${BI_BASE}/dt=${d}/_SUCCESS', 'JSONAsString')" 2>&1 | grep -o -E '^[0-9]+$|Code: [0-9]+' | head -1)
    echo "BI s3() 讀昨天的 _SUCCESS（${d}）：${r}（應為數字；Code 491 代表名單漏了 bucket）"
    [[ $r =~ ^[0-9]+$ ]] || fail=1
    e=$(ch "$pod" -q "SYSTEM RELOAD DICTIONARY signoz_traces.operators" 2>&1 | grep -o -E 'Code: [0-9]+.{0,120}')
    [[ -z $e ]] || { echo "operators 字典重載失敗：$e"; fail=1; }
    ch "$pod" -q "SELECT name, status, element_count, substring(last_exception, 1, 120) AS last_exception FROM system.dictionaries WHERE database = 'signoz_traces' FORMAT PrettyCompactMonoBlock"
    # NOT_LOADED 是還沒被用過（lazy load），不算錯；FAILED 或有 last_exception 才算
    ok=$(ch "$pod" -q "SELECT countIf(name = 'operators' AND status = 'LOADED') = 1 AND countIf(status IN ('FAILED','FAILED_AND_RELOADING') OR last_exception != '') = 0 FROM system.dictionaries WHERE database = 'signoz_traces'")
    [[ $ok == 1 ]] || { echo "字典有錯（看上表 status / last_exception）"; fail=1; }
  done
  [[ $fail -eq 0 ]] && echo "全部通過" || { echo "有項目未通過"; exit 1; }
  exit 0
fi

echo "=== 0. DETACH 中的物件（各 pod）"
for pod in "${PODS[@]}"; do
  rows=$(ch "$pod" -q "SELECT database, table, is_permanently, metadata_path FROM system.detached_tables ORDER BY database, table FORMAT TSV") || { echo "$pod 查詢失敗"; continue; }
  [[ -z $rows ]] && { echo "${pod}：無"; continue; }
  while IFS=$'\t' read -r db t perm path; do
    sql=$(kubectl -n $NS exec "$pod" -c clickhouse -- sh -c "cat '/var/lib/clickhouse/$path' 2>/dev/null || cat '/var/lib/clickhouse/$path.detached' 2>/dev/null" < /dev/null)
    kind=$(grep -o -E 'ENGINE = [A-Za-z0-9]+|SOURCE\([A-Z_]+' <<<"$sql" | head -1)
    tgt=$(grep -o -E "[a-z0-9+]+://([^@/' ]*@)?[A-Za-z0-9.-]+(:[0-9]+)?|HOST '[^']+'|kafka_broker_list = '[^']+'" <<<"$sql" | sed -E "s#://[^@/' ]*@#://#" | sort -u | tr '\n' ' ')
    printf '%s\t%s.%s\tpermanent=%s\t%s\t%s\n' "$pod" "$db" "$t" "$perm" "${kind:-?}" "$tgt"
  done <<<"$rows"
done

pod=${PODS[0]}
echo; echo "=== 1. 字典來源（兩顆合併；來源類型與主機）"
ch "$pod" -q "
SELECT hostName() AS host, database, name,
       extract(create_table_query, 'SOURCE\\\\(([A-Z_]+)') AS source_type,
       $(hosts_of create_table_query) AS targets
FROM clusterAllReplicas('cluster', system.tables)
WHERE engine = 'Dictionary'
ORDER BY database, name, host
FORMAT PrettyCompactMonoBlock" 2>&1

echo; echo "=== 2. 會連外部的表引擎與資料庫引擎（兩顆合併）"
ch "$pod" -q "
SELECT hostName() AS host, database, name, engine, $(hosts_of engine_full) AS targets
FROM clusterAllReplicas('cluster', system.tables)
WHERE engine IN ('URL','S3','S3Queue','AzureBlobStorage','AzureQueue','HDFS','MySQL','PostgreSQL','MaterializedPostgreSQL',
                 'MongoDB','Redis','Kafka','RabbitMQ','NATS','ODBC','JDBC','SQLite','Hive','ExternalDistributed','Iceberg','DeltaLake','Hudi')
ORDER BY database, name, host
FORMAT PrettyCompactMonoBlock" 2>&1
ch "$pod" -q "
SELECT hostName() AS host, name AS database, engine
FROM clusterAllReplicas('cluster', system.databases)
WHERE engine NOT IN ('Atomic','Ordinary','Memory','Lazy','Replicated')
ORDER BY name, host
FORMAT PrettyCompactMonoBlock" 2>&1

echo; echo "=== 3. 近 ${DAYS} 天用到的外部表函式與目標主機（排除 11/07 攻擊日）"
ch "$pod" -q "
SELECT f AS func, user, toString(address) AS addr,
       arrayStringConcat(arraySlice(arrayDistinct(splitByChar(',', arrayStringConcat(groupUniqArray($(hosts_of query)), ','))), 1, 6), ',') AS hosts_sample,
       count() AS n, countIf(exception_code = 491) AS blocked_491, min(event_date) AS first, max(event_date) AS last
FROM clusterAllReplicas('cluster', system.query_log)
ARRAY JOIN used_table_functions AS f
WHERE event_date >= today() - ${DAYS} AND event_date != '2026-11-07' AND type != 'QueryStart'
  AND f IN ('url','urlCluster','s3','s3Cluster','gcs','remote','remoteSecure','mysql','postgresql','mongodb','redis','hdfs','azureBlobStorage','iceberg','deltaLake','hudi','odbc','jdbc','sqlite')
GROUP BY func, user, addr
ORDER BY n DESC
FORMAT PrettyCompactMonoBlock" 2>&1
echo
echo "對照 CRD 名單：signoz-format-data 的 S3、dal-prod.5gfafa.com:8080（冷層 signoz-data-clickhouse 刻意不列，S3 disk 不受名單影響）。"
echo "清單外的主機若是正當用途，先加進 CRD/clickhouse.yaml 再套用；連 localhost 的字典不受名單影響。"
echo "第 0 段若有 URL/MySQL/PostgreSQL/MongoDB/Redis/S3 等引擎連名單外主機，要在套用名單前 ATTACH 再 DROP。"
