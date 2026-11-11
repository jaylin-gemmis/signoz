#!/usr/bin/env bash
# 唯讀：ClickHouse 本地硬碟用量盤點（盤變大時、升級前後用）。只讀 system 表的 metadata，第 3 項讀今天的 text_log。
#   P=chi-signoz-cluster-0-1-0（指定 pod，預設第一顆；兩顆的本地盤是各自的，要比對就各跑一次）
set -u
NS=signoz
P=${P:-$(kubectl -n $NS get pods -l clickhouse.altinity.com/chi=signoz -o name | sed 's#pod/##' | head -1)}
CH=${CH:-"kubectl -n $NS exec $P -c clickhouse -- clickhouse-client"}
q() { echo; echo "=== $1"; $CH -q "$2" 2>&1; }
echo "查詢用 pod: $P"

q "1. 本地硬碟上最大的 20 張表（oldest/newest = 最舊/最新分區）" "
SELECT database, table, formatReadableSize(sum(bytes_on_disk)) AS size, min(partition) AS oldest, max(partition) AS newest
FROM system.parts WHERE active AND disk_name = 'default'
GROUP BY database, table ORDER BY sum(bytes_on_disk) DESC LIMIT 20 FORMAT PrettyCompactMonoBlock"

# 升版時 system log 表結構若有變，舊表會被改名成 xxx_log_0、_1…，新的另建，舊的不會自己消失
q "2. system log 表的 TTL（ttl 空白 = 沒設，會一直長；名字帶 _0/_1 的是升版留下的舊表）" "
SELECT t.name, formatReadableSize(sum(p.bytes_on_disk)) AS size,
       replaceRegexpOne(extract(any(t.create_table_query), 'TTL .*'), ' SETTINGS .*', '') AS ttl
FROM system.tables AS t LEFT JOIN system.parts AS p ON p.database = t.database AND p.table = t.name AND p.active
WHERE t.database = 'system' AND match(t.name, '_log(_[0-9]+)?\$')
GROUP BY t.name ORDER BY sum(p.bytes_on_disk) DESC FORMAT PrettyCompactMonoBlock"

q "3. text_log 今天各等級的筆數（Trace/Debug 佔大宗 = 記錄等級開太細）" "
SELECT level, count() AS rows FROM system.text_log WHERE event_date = today()
GROUP BY level ORDER BY rows DESC FORMAT PrettyCompactMonoBlock"

q "4. SigNoz 與 system 以外的表（找來路不明的表）" "
SELECT database, name, engine, metadata_modification_time AS modified, total_rows,
       formatReadableSize(total_bytes) AS size, substring(create_table_query, 1, 160) AS create_head
FROM system.tables
WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
  AND NOT startsWith(database, 'signoz_')
ORDER BY total_bytes DESC FORMAT Vertical"
