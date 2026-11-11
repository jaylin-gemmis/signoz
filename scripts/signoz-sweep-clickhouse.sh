#!/usr/bin/env bash
# 唯讀：ClickHouse 全面掃一次有沒有殘留（2026-11-07 入侵後、升版前用；之後定期健檢也可以跑）。兩顆各掃一次，ZooKeeper 掃一次。
#   A. 會自己再跑的：DETACH 中的表、refreshable MV、MV、dictionary、Kafka／外部引擎表、mutation、進行中的查詢、BACKUP、ON CLUSTER 佇列
#   B. 之後可再利用的：default 的帳號管理權、clickhouse_operator 預設密碼、SQL 建的帳號／角色／設定檔／配額／row policy 與其權限、SQL 自訂函式、named collection、workload
#   C. 改過既有表：最近被改定義的表、欄位 DEFAULT/MATERIALIZED 帶外部函式、TTL／disk 把資料搬去別處、detached parts
#   D. 清理之後（CUTOFF 起）還有沒有人在下 DDL、用外部表函式（query_log＋text_log；text_log 抓得到 log_queries=0 的）
#   E. 檔案系統：user_files／user_scripts／user_defined／named_collections／access、metadata 裡近期變動的 .sql、設定目錄、容器行程
#   F. ZooKeeper 新節點、孤兒路徑、假 replica、ON CLUSTER 任務；兩顆 replica 表定義不一致
# 不改任何東西；輸出遮掉密碼／token／長字串，存到 $OUT（預設證據資料夾）。
# 用法：bash scripts/signoz-sweep-clickhouse.sh        SINCE=2026-11-01（「最近改過」的起點）  CUTOFF='2026-11-10 09:36:01'（清理起點）
set -u
NS=signoz
PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
SINCE=${SINCE:-2026-11-01}
CUTOFF=${CUTOFF:-2026-11-10 09:36:01}
OUT=${OUT:-$HOME/incident-2026-11-07-evidence/sweep-clickhouse-$(date -u +%Y%m%dT%H%M%SZ).txt}
MASK="$(cd "$(dirname "$0")" && pwd)/mask-secrets.pl"   # 共用遮罩：密碼／token／長亂碼

ch() { local pod=$1; shift; kubectl -n $NS exec "$pod" -c clickhouse -- clickhouse-client --max_execution_time 300 "$@"; }
sh_in() { kubectl -n $NS exec "$1" -c clickhouse -- sh -c "$2" 2>&1; }
# 以下 SQL 片段放在單引號裡，反斜線原樣進到 ClickHouse 字串（\\b → 正規式 \b）
EXT='(?i)\\b(url|s3|s3Cluster|urlCluster|remote|remoteSecure|mysql|postgresql|mongodb|redis|sqlite|file|fileCluster|hdfs|hdfsCluster|azureBlobStorage|azureBlobStorageCluster|gcs|oss|cosn|iceberg[A-Za-z]*|deltaLake[A-Za-z]*|hudi[A-Za-z]*|hive|arrowFlight|executable|jdbc|odbc|input|dictGet[A-Za-z]*|dictionary)\\s*\\('
# text_log 的 executeQuery 訊息開頭：(from addr) 後面可能跟 (comment: …)／(query 1, line 1) 之類的括號
# comment 由客戶端決定、可能夾帶 )，用非貪婪比對；語句前的 -- 與 /* */ 註解也跳過
TL_HEAD='^\\(from [^)]*\\)(\\s*\\((?:comment|query [0-9]|initial_query_id)[^\\n]*?\\))*\\s*((/\\*.*?\\*/|--[^\\n]*\\n)\\s*)*'
DDL_WORDS='(CREATE|ALTER|DROP|UNDROP|ATTACH|DETACH|RENAME|EXCHANGE|TRUNCATE|OPTIMIZE|KILL|GRANT|REVOKE|SYSTEM|BACKUP|RESTORE|DELETE\\s+FROM|SET\\s+(DEFAULT\\s+)?ROLE|INSERT\\s+INTO\\s+(TABLE\\s+)?FUNCTION)\\b'
SUS_ENGINES="'URL','S3','S3Queue','File','Kafka','MySQL','PostgreSQL','MaterializedPostgreSQL','MongoDB','Redis','SQLite','Executable','ExecutablePool','HDFS','JDBC','ODBC','RabbitMQ','NATS','AzureBlobStorage','AzureQueue','Buffer','Merge','Distributed','Dictionary','FileLog','EmbeddedRocksDB','Iceberg','DeltaLake','Hudi','KeeperMap','Hive','IcebergS3','DeltaLakeS3','ArrowFlight'"
NORMAL_DBS="'system','INFORMATION_SCHEMA','information_schema'"
# operator helm 預設密碼 clickhouse_operator_password 的 sha256（只拿來比對，不印任何密碼）
OP_DEFAULT_SHA=$(printf %s clickhouse_operator_password | shasum -a 256 | cut -d' ' -f1)
SINCE_MIN=$(( ( $(date -u +%s) - $(date -u -j -f '%F %T' "$SINCE 00:00:00" +%s 2>/dev/null || date -u -d "$SINCE" +%s) ) / 60 + 1 ))

main() {
for P in "${PODS[@]}"; do
  echo; echo "################################ $P"
  q() { echo; echo "=== $1"; ch "$P" -q "$2" 2>&1; }

  echo; echo "######## A. 會自己再跑的東西"
  q "A1. 資料庫（正常：default、signoz_*、system、information_schema；sre_security_audit 是 11/10 root 建的）" "
SELECT name, engine, uuid FROM system.databases ORDER BY name FORMAT PrettyCompactMonoBlock"
  q "A2. signoz_* 與 system 以外的所有表（正常：只剩待安全部門決定的 i3385_buf*／i3357_t1，和 sre_security_audit 的兩個 view）" "
SELECT database, name, engine, metadata_modification_time AS modified, total_rows
FROM system.tables WHERE database NOT IN ($NORMAL_DBS) AND NOT startsWith(database, 'signoz_')
ORDER BY database, name FORMAT PrettyCompactMonoBlock"
  q "A3. DETACH 中的表（重啟會自動掛回；正常：空）" "
SELECT database, table, is_permanently FROM system.detached_tables FORMAT PrettyCompactMonoBlock"
  q "A4. refreshable MV（定時自己跑；正常：空）" "
SELECT database, view, status, last_success_time, next_refresh_time FROM system.view_refreshes FORMAT PrettyCompactMonoBlock"
  q "A5. MV／View：signoz_* 以外的，或內容含外部函式的（正常：空；signoz 的 view 帶外部函式也算）" "
SELECT database, name, engine, metadata_modification_time AS modified, substring(create_table_query, 1, 300) AS q
FROM system.tables WHERE engine IN ('MaterializedView', 'View', 'LiveView', 'WindowView') AND database NOT IN ($NORMAL_DBS)
  AND (NOT startsWith(database, 'signoz_') OR match(create_table_query, '$EXT'))
FORMAT Vertical"
  q "A6. signoz_* 的 MV 清單（核對：只有 SigNoz 內建的和我們自己的 *_mv）" "
SELECT database, name, metadata_modification_time AS modified FROM system.tables
WHERE engine = 'MaterializedView' AND startsWith(database, 'signoz_') ORDER BY database, name FORMAT PrettyCompactMonoBlock"
  q "A7. Dictionary（正常：signoz_traces.operators，來源 HTTP dal-prod.5gfafa.com:8080）" "
SELECT database, name, origin, status, last_successful_update_time AS last_ok, lifetime_min, lifetime_max,
       substring(source, 1, 160) AS source, substring(last_exception, 1, 120) AS err
FROM system.dictionaries FORMAT Vertical"
  q "A8. 會連外部或轉向別處的引擎表（正常：只有 signoz_* 互指的 Distributed）" "
SELECT database, name, engine, metadata_modification_time AS modified, substring(create_table_query, 1, 240) AS q
FROM system.tables WHERE engine IN ($SUS_ENGINES)
  AND NOT (startsWith(database, 'signoz_') AND engine = 'Distributed' AND match(create_table_query, 'Distributed\\\\(''cluster'', ''signoz_'))
FORMAT Vertical"
  q "A9. Kafka consumer（正常：空）" "SELECT database, table, consumer_id, assignments.topic FROM system.kafka_consumers FORMAT PrettyCompactMonoBlock"
  q "A10. 未完成的 mutation，與 ${SINCE} 之後所有 mutation（DELETE/UPDATE/改 TTL 都會留在這）" "
SELECT database, table, mutation_id, create_time, is_done, substring(command, 1, 160) AS command, substring(latest_fail_reason, 1, 80) AS fail
FROM system.mutations WHERE NOT is_done OR create_time >= '$SINCE' ORDER BY create_time FORMAT PrettyCompactMonoBlock"
  q "A11. 現在正在跑的查詢（自己這條除外）" "
SELECT user, toString(address) AS addr, elapsed, substring(replaceRegexpAll(query, '\\\\s+', ' '), 1, 160) AS q
FROM system.processes WHERE query_id != queryID() FORMAT PrettyCompactMonoBlock"
  q "A12. BACKUP／RESTORE 紀錄（正常：空）" "SELECT id, name, status, start_time, end_time FROM system.backups FORMAT PrettyCompactMonoBlock"
  q "A13. ON CLUSTER 佇列 ${SINCE} 之後的項目" "
SELECT entry, host, status, query_create_time, substring(query, 1, 160) AS q FROM system.distributed_ddl_queue
WHERE query_create_time >= '$SINCE' ORDER BY query_create_time FORMAT PrettyCompactMonoBlock"

  q "A14. replica 狀態異常（唯讀、佇列卡住、replica 數不是 2；正常：空）" "
SELECT database, table, is_readonly, total_replicas, active_replicas, queue_size, substring(last_queue_update_exception, 1, 100) AS err
FROM system.replicas WHERE is_readonly OR total_replicas != 2 OR active_replicas != 2 OR queue_size > 50 FORMAT PrettyCompactMonoBlock"
  q "A15. replication 佇列裡 ${SINCE} 之後、還沒做完的項目（假 replica 推來的 part 會卡在這）" "
SELECT database, table, type, create_time, source_replica, new_part_name, num_tries, substring(last_exception, 1, 100) AS err
FROM system.replication_queue WHERE create_time >= '$SINCE' ORDER BY create_time LIMIT 50 FORMAT PrettyCompactMonoBlock"

  echo; echo "######## B. 之後可再利用的東西"
  echo; echo "=== B0. default 實際有沒有這些權限（CHECK GRANT 已算進 partial revoke；1=有 0=沒有。ACCESS MANAGEMENT=1 → 能用 SQL 建帳號／設定檔）"
  for g in "ACCESS MANAGEMENT" "CREATE USER" "CREATE SETTINGS PROFILE" "CREATE ROW POLICY" "CREATE FUNCTION" "NAMED COLLECTION ADMIN" "SYSTEM" "BACKUP"; do
    printf '  %-26s %s\n' "$g" "$(ch "$P" -q "CHECK GRANT $g ON *.*" 2>&1 | tail -1)"
  done
  q "B0b. SHOW ACCESS（一次列出所有存取實體的建立語句；密碼不會顯示）" "SHOW ACCESS"
  q "B1. 帳號／角色／設定檔／配額／row policy（storage=local_directory 代表是 SQL 建的）" "
SELECT * FROM (
  SELECT 'user' AS kind, name, storage, toString(host_ip) AS hosts, toString(host_names_regexp) AS host_re FROM system.users
  UNION ALL SELECT 'role', name, storage, '', '' FROM system.roles
  UNION ALL SELECT 'profile', name, storage, '', '' FROM system.settings_profiles
  UNION ALL SELECT 'quota', name, storage, '', '' FROM system.quotas
  UNION ALL SELECT 'row_policy', name, storage, '', '' FROM system.row_policies)
ORDER BY kind, name FORMAT PrettyCompactMonoBlock"
  q "B2. default 以外所有帳號／角色的權限與角色指派（正常：只有 sre_audit_reader 對 sre_security_audit 的 SELECT）" "
SELECT 'grant' AS t, ifNull(user_name, '') AS user, ifNull(role_name, '') AS role, toString(access_type) AS access, ifNull(database, '*') AS db, ifNull(table, '*') AS tbl,
       if(is_partial_revoke, 'REVOKE', '') AS revoke
FROM system.grants WHERE ifNull(user_name, '') != 'default'
UNION ALL SELECT 'role_grant', ifNull(user_name, ''), granted_role_name, '', '', '', '' FROM system.role_grants
FORMAT PrettyCompactMonoBlock"
  q "B3. 設定檔內容（SQL 建的設定檔可偷改帳號行為，例如 log_queries=0；正常：只有 user_name=default、inherit_profile=default 那一列）" "
SELECT profile_name, user_name, role_name, setting_name, value, inherit_profile FROM system.settings_profile_elements
WHERE ifNull(profile_name, '') NOT IN ('default', 'readonly') FORMAT PrettyCompactMonoBlock"
  q "B4. 非內建函式（SQL UDF／executable UDF；正常：空）" "
SELECT name, origin, substring(create_query, 1, 200) AS q FROM system.functions WHERE origin != 'System' FORMAT Vertical"
  q "B5. named collection（存連線資訊；正常：空）" "SELECT name, source, mapKeys(collection) AS fields FROM system.named_collections FORMAT PrettyCompactMonoBlock"
  q "B6. workload／resource（正常：空）" "
SELECT 'workload' AS t, name, substring(create_query, 1, 160) AS q FROM system.workloads
UNION ALL SELECT 'resource', name, substring(create_query, 1, 160) FROM system.resources FORMAT PrettyCompactMonoBlock"
  echo; echo "=== B7. clickhouse_operator 是不是 helm 預設密碼（有帳號管理權；從 kafka-ui 之類的地方直連就能用。只印是／否）"
  n=$(kubectl -n $NS exec "$P" -c clickhouse -- sh -c "grep -R -l -e '$OP_DEFAULT_SHA' -e '>clickhouse_operator_password<' /etc/clickhouse-server/users.d /etc/clickhouse-server/users.xml /var/lib/clickhouse/preprocessed_configs/users.xml 2>/dev/null | wc -l" 2>/dev/null | tr -d ' ')
  if [[ ! $n =~ ^[0-9]+$ ]]; then echo "檢查失敗（kubectl exec 沒有回傳數字），請重跑"
  elif [[ $n == 0 ]]; then echo "不是預設密碼"
  else echo "!! clickhouse_operator 仍是預設密碼（${n} 個設定檔命中），要換"; fi

  echo; echo "######## C. 既有表有沒有被改"
  q "C1. ${SINCE} 之後定義被改過的表（我們自己的 ALTER／新建也會出現，逐一認）" "
SELECT database, name, engine, metadata_modification_time AS modified FROM system.tables
WHERE database NOT IN ($NORMAL_DBS) AND metadata_modification_time >= '$SINCE' ORDER BY modified FORMAT PrettyCompactMonoBlock"
  q "C2. 欄位 DEFAULT／MATERIALIZED／ALIAS 帶外部函式或字典（正常：只有我們已知的 dictGet operators）" "
SELECT database, table, name, default_kind, substring(default_expression, 1, 160) AS expr FROM system.columns
WHERE database NOT IN ($NORMAL_DBS) AND default_expression != '' AND match(default_expression, '$EXT')
FORMAT PrettyCompactMonoBlock"
  q "C3. TTL 搬資料的目的地不是 s3／s3_cold／default 的（正常：空）" "
SELECT database, name, arrayStringConcat(extractAll(create_table_query, '(?i)TO (?:DISK|VOLUME) ''([^'']+)'''), ',') AS targets
FROM system.tables WHERE database NOT IN ($NORMAL_DBS) AND match(create_table_query, '(?i)TO (DISK|VOLUME)')
  AND NOT match(targets, '^(s3|s3_cold|default)(,(s3|s3_cold|default))*$')
FORMAT PrettyCompactMonoBlock"
  q "C4. 表自帶 disk = …／非 tiered 的 storage_policy（可把資料寫到別人的 S3；正常：空）" "
SELECT database, name, extract(create_table_query, '(?i)storage_policy\\\\s*=\\\\s*''([^'']+)''') AS policy,
       match(create_table_query, '(?i)\\\\bdisk\\\\s*=') AS has_disk_setting
FROM system.tables WHERE database NOT IN ($NORMAL_DBS)
  AND (has_disk_setting OR policy NOT IN ('', 'tiered', 'default'))
FORMAT PrettyCompactMonoBlock"
  q "C5. disk 與 storage policy（正常：disk default、s3_cold；policy default、tiered）" "
SELECT 'disk' AS t, name, toString(type) AS type, path, '' AS disks FROM system.disks
UNION ALL SELECT 'policy', policy_name, volume_name, '', arrayStringConcat(disks, ',') FROM system.storage_policies
FORMAT PrettyCompactMonoBlock"
  q "C6. detached parts（依原因統計；攻擊者 DETACH PART 也會出現在這）" "
SELECT database, table, reason, count() AS parts, min(modification_time) AS first, max(modification_time) AS last
FROM system.detached_parts GROUP BY database, table, reason ORDER BY last DESC LIMIT 50 FORMAT PrettyCompactMonoBlock"

  echo; echo "######## D. 清理之後（${CUTOFF} 起）還有誰在動"
  q "D1. query_log：非 SELECT／INSERT 的操作，依來源與語句分組（認得出來的：SigNoz/collector/migrator、BI 匯出、::1 我們的腳本、10.168.x root 監控）" "
SELECT user, toString(address) AS addr, client_name, toString(query_kind) AS kind, count() AS n, min(event_time) AS first, max(event_time) AS last,
       any(substring(replaceRegexpAll(query, '\\\\s+', ' '), 1, 140)) AS sample
FROM system.query_log
WHERE event_time >= '$CUTOFF' AND type != 'QueryStart' AND query_kind NOT IN ('Select', 'Insert')
GROUP BY user, addr, client_name, kind, normalizedQueryHash(query) ORDER BY first LIMIT 150 FORMAT PrettyCompactMonoBlock"
  q "D2. query_log：用到外部表函式或 file() 的（正常：只有 BI 匯出的 s3 與我們的檢查腳本）" "
SELECT user, toString(address) AS addr, used_table_functions AS fns, count() AS n, countIf(exception_code != 0) AS failed,
       min(event_time) AS first, max(event_time) AS last, any(substring(replaceRegexpAll(query, '\\\\s+', ' '), 1, 140)) AS sample
FROM system.query_log
WHERE event_time >= '$CUTOFF' AND type != 'QueryStart'
  AND arrayExists(f -> match(lower(f), '^(url|urlcluster|s3|s3cluster|remote|remotesecure|mysql|postgresql|mongodb|redis|sqlite|file|filecluster|hdfs|hdfscluster|azureblobstorage|azureblobstoragecluster|gcs|oss|cosn|iceberg.*|deltalake.*|hudi.*|hive|arrowflight|executable|jdbc|odbc|input)$'), used_table_functions)
GROUP BY user, addr, fns, normalizedQueryHash(query) ORDER BY first FORMAT PrettyCompactMonoBlock"
  q "D0. text_log 有沒有記到每條語句（executeQuery 是 Debug 等級；0 筆代表 D2b／D3／D4 查不到東西，不能當成乾淨）" "
SELECT count() AS execute_query_rows, min(event_time) AS first, max(event_time) AS last FROM system.text_log
WHERE event_time >= '$CUTOFF' AND logger_name = 'executeQuery' FORMAT PrettyCompactMonoBlock"
  q "D2b. text_log：用到外部表函式的語句（log_queries=0 時 query_log 沒紀錄，靠這裡；依語句分組）" "
SELECT count() AS n, min(event_time) AS first, max(event_time) AS last,
       any(substring(replaceRegexpAll(message, '\\\\s+', ' '), 1, 200)) AS sample
FROM system.text_log
WHERE event_time >= '$CUTOFF' AND logger_name = 'executeQuery' AND match(message, '$EXT') AND NOT match(message, '(?i)\\\\bdictGet')
GROUP BY normalizeQuery(replaceRegexpOne(message, '${TL_HEAD}', '')) ORDER BY first LIMIT 100 FORMAT PrettyCompactMonoBlock"
  q "D3. text_log：DDL／權限／SYSTEM／BACKUP 類語句（log_queries=0 也躲不掉；依語句分組）" "
SELECT count() AS n, min(event_time) AS first, max(event_time) AS last,
       any(substring(replaceRegexpAll(message, '\\\\s+', ' '), 1, 200)) AS sample
FROM system.text_log
WHERE event_time >= '$CUTOFF' AND logger_name = 'executeQuery' AND match(message, '(?i)${TL_HEAD}${DDL_WORDS}')
GROUP BY normalizeQuery(replaceRegexpOne(message, '${TL_HEAD}', '')) ORDER BY first LIMIT 150 FORMAT PrettyCompactMonoBlock"
  q "D4. text_log：關掉 query_log 的語句或 HTTP 參數（攻擊者用的手法；正常：空）" "
SELECT event_time, substring(replaceRegexpAll(message, '\\\\s+', ' '), 1, 200) AS m FROM system.text_log
WHERE event_time >= '$CUTOFF' AND match(message, '(?i)log_queries(\\\\s*=\\\\s*|=)(0|false)')
ORDER BY event_time LIMIT 50 FORMAT PrettyCompactMonoBlock"

  q "D5. ${SINCE} 起 default 以外帳號的登入來源（clickhouse_operator 應只來自 operator pod；sre_audit_reader 只來自 10.168.x）" "
SELECT user, toString(address) AS addr, client_name, count() AS n, min(event_time) AS first, max(event_time) AS last
FROM system.query_log WHERE event_date >= '$SINCE' AND type != 'QueryStart' AND user != 'default'
GROUP BY user, addr, client_name ORDER BY first FORMAT PrettyCompactMonoBlock"
  q "D6. session_log：${SINCE} 起登入失敗（沒開 session_log 會報表不存在，可忽略）" "
SELECT user, toString(client_address) AS addr, auth_type, count() AS n, min(event_time) AS first, max(event_time) AS last
FROM system.session_log WHERE event_date >= '$SINCE' AND type = 'LoginFailure'
GROUP BY user, addr, auth_type ORDER BY first FORMAT PrettyCompactMonoBlock"

  echo; echo "######## E. 檔案系統與行程"
  echo; echo "=== E1. 特殊目錄（user_files 應該只剩 11/07 那 4 個檔待刪；其餘正常：空或不存在）"
  sh_in "$P" 'cd /var/lib/clickhouse 2>/dev/null || exit; for d in user_files user_scripts user_defined named_collections workload access backups metadata_dropped tmp format_schemas; do echo "--- $d"; ls -la --time-style=+%F_%T "$d" 2>&1 | head -40; done'
  echo; echo "=== E2. metadata 裡 ${SINCE} 之後變動、或副檔名不是 .sql（.detached/.tmp…）的定義檔"
  sh_in "$P" "cd /var/lib/clickhouse 2>/dev/null || exit; find -L metadata -maxdepth 2 -name '*.sql*' \\( -mmin -$SINCE_MIN -o ! -name '*.sql' \\) 2>/dev/null | grep -v "^metadata/system/" | head -100 | while read -r f; do ls -lL --time-style=+%F_%T \"\$f\"; done"
  echo; echo "=== E3. 設定檔目錄（看有沒有不認識的檔或近期變動）"
  sh_in "$P" 'for d in /etc/clickhouse-server/config.d /etc/clickhouse-server/users.d /etc/clickhouse-server/conf.d /var/lib/clickhouse/preprocessed_configs; do echo "--- $d"; ls -laL --time-style=+%F_%T "$d" 2>&1 | head -30; done'
  echo; echo "=== E4. 容器內行程（正常：只有 clickhouse-server 與這次 exec 進來的 sh／ls）"
  sh_in "$P" 'for p in /proc/[0-9]*; do c=$(tr "\0" " " < $p/cmdline 2>/dev/null); [ -n "$c" ] && echo "${p#/proc/} $(stat -c %y $p 2>/dev/null | cut -c1-19) $c" | cut -c1-200; done'
  echo; echo "=== E5. 容器內 /tmp、/root、/home（正常：空或只有 clickhouse 自己的暫存）"
  sh_in "$P" 'ls -la --time-style=+%F_%T /tmp /root /home 2>&1 | head -40'
done

echo; echo "################################ F. ZooKeeper 與跨 replica 比對（只掃一次）"
P=${PODS[0]}
echo; echo "=== F1. 頂層、/clickhouse、/clickhouse/tables、/clickhouse/task_queue 底下的節點（標 <== 新 的是 11/07 之後建立）"
ch "$P" -q "
SELECT path, name, ctime, mtime, numChildren, if(ctime >= '2026-11-07 00:00:00', '<== 新', '') AS flag
FROM system.zookeeper WHERE path IN ('/', '/clickhouse', '/clickhouse/tables', '/clickhouse/task_queue')
ORDER BY path, ctime FORMAT PrettyCompactMonoBlock" 2>&1
echo; echo "=== F2. /clickhouse/tables 下兩層內、兩顆都沒有對應表的路徑（孤兒；之後建同路徑的表會撿到舊資料）"
ch "$P" -q "
WITH (SELECT groupUniqArray(zookeeper_path) FROM clusterAllReplicas('cluster', system.replicas)) AS used
SELECT p AS path FROM (
  SELECT concat(path, '/', name) AS p FROM system.zookeeper WHERE path = '/clickhouse/tables'
  UNION ALL SELECT concat(path, '/', name) FROM system.zookeeper
  WHERE path IN (SELECT concat('/clickhouse/tables/', name) FROM system.zookeeper WHERE path = '/clickhouse/tables'))
WHERE NOT arrayExists(u -> startsWith(u, p) OR startsWith(p, u), used)
ORDER BY path FORMAT PrettyCompactMonoBlock" 2>&1
echo; echo "=== F2b. 每張 replicated 表在 ZooKeeper 登記的 replica，不是我們兩顆的（假 replica 可讓正牌去抓惡意 part；正常：空）"
ch "$P" -q "
WITH (SELECT groupUniqArray(replica_name) FROM clusterAllReplicas('cluster', system.replicas)) AS ours
SELECT path, name AS replica, ctime FROM system.zookeeper
WHERE path IN (SELECT DISTINCT concat(zookeeper_path, '/replicas') FROM system.replicas) AND NOT has(ours, name)
ORDER BY path FORMAT PrettyCompactMonoBlock" 2>&1
echo; echo "=== F2c. ON CLUSTER 佇列（ZooKeeper 裡的 DDL 任務）11/07 之後建立的（直連 ZK 塞任務 = 兩顆都以 default 執行；逐筆認）"
ch "$P" -q "
SELECT name, ctime, substring(replaceRegexpAll(value, '\\\\s+', ' '), 1, 200) AS entry FROM system.zookeeper
WHERE path = '/clickhouse/task_queue/ddl' AND ctime >= '2026-11-07 00:00:00' ORDER BY ctime FORMAT PrettyCompactMonoBlock" 2>&1
echo; echo "=== F3. 兩顆 replica 表定義不一致、或只存在其中一顆（正常：只有 default 裡單機的 buf 表）"
ch "$P" -q "
SELECT database, name, uniqExact(cityHash64(create_table_query)) AS variants, groupArray(h) AS hosts
FROM (SELECT database, name, create_table_query, hostName() AS h FROM clusterAllReplicas('cluster', system.tables) WHERE database NOT IN ($NORMAL_DBS))
GROUP BY database, name HAVING variants > 1 OR count() = 1 ORDER BY database, name FORMAT PrettyCompactMonoBlock" 2>&1
}

umask 077; mkdir -p "$(dirname "$OUT")"
main 2>&1 | perl "$MASK" | tee "$OUT"
echo; echo "完整輸出：$OUT"
