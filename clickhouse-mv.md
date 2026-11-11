# ClickHouse Materialized Views for SigNoz Dashboard

## Overview

將 SigNoz traces 原始資料預聚合成 MV，加速 dashboard 查詢。所有 MV 使用 5 分鐘粒度，TTL 15 天。
所有 MV 皆包含 `operator_id` 欄位，使用 `attributes_string['game.operator_id']`。

---

## MV 1: spin_stats_5m — Spin 金額統計

用途：按國家/幣別統計 spin bet 總額（Pie chart）

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.spin_stats_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    operator_id LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    currency LowCardinality(String),
    total_bet_amount AggregateFunction(sum, Float64),
    spin_count AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, operator_id, country_iso_code, region_name, currency, time_bucket)
TTL time_bucket + INTERVAL 15 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.spin_stats_mv ON CLUSTER 'cluster'
TO signoz_traces.spin_stats_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    attributes_string['spin.currency'] AS currency,
    sumState(attributes_number['spin.bet_amount']) AS total_bet_amount,
    countState() AS spin_count
FROM signoz_traces.signoz_index_v3
WHERE name = 'spin'
GROUP BY time_bucket, environment, service_name, operator_id, country_iso_code, region_name, currency;
"
```

### 回填 5 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
INSERT INTO signoz_traces.spin_stats_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    attributes_string['spin.currency'] AS currency,
    sumState(attributes_number['spin.bet_amount']) AS total_bet_amount,
    countState() AS spin_count
FROM signoz_traces.signoz_index_v3
WHERE name = 'spin'
  AND timestamp >= now() - INTERVAL 5 DAY
GROUP BY time_bucket, environment, service_name, operator_id, country_iso_code, region_name, currency
"
```

### SigNoz Dashboard Query

**Pie — 按國家：**

```sql
SELECT
    country_iso_code AS label,
    sumMerge(total_bet_amount) / 100 AS __result_0
FROM signoz_traces.spin_stats_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND environment IN {{.Environment}}
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
GROUP BY label
ORDER BY __result_0 DESC
```

**Pie — 按幣別：**

```sql
SELECT
    currency AS label,
    sumMerge(total_bet_amount) / 100 AS __result_0
FROM signoz_traces.spin_stats_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND environment IN {{.Environment}}
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
GROUP BY label
ORDER BY __result_0 DESC
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.spin_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.spin_stats_5m ON CLUSTER 'cluster';
"
```

---

## MV 2: stage_stats_5m — 載入階段 Avg / P50 / P90 / P95 / P99

> **2026-08-13 語意修正（v2）**：原版 quantile 取 `game.stage_duration_ms`（僅與前一 funnel 事件的差值），
> 造成 init_to_startable p50 顯示 246ms、實際 span 區間為 7.9s（32 倍誤差）。
> 現改為 `durationNano`（實際 span 區間，同 MV 3/4），並新增 p90、900s 離群上限、TTL 15→90 天。
> 舊資料語意錯誤不保留：升級 = DROP 舊表重建 + 30 天回填（見下）。

用途：Table 顯示各 stage 的平均及 P50/P95/P99 延遲，含國家/營運商篩選

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.stage_stats_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    stage LowCardinality(String),
    operator_id LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    avg_duration AggregateFunction(avg, Float64),
    duration_p50 AggregateFunction(quantile(0.50), Float64),
    duration_p90 AggregateFunction(quantile(0.90), Float64),
    duration_p95 AggregateFunction(quantile(0.95), Float64),
    duration_p99 AggregateFunction(quantile(0.99), Float64),
    cnt AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, stage, operator_id, country_iso_code, region_name, time_bucket)
TTL time_bucket + INTERVAL 90 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.stage_stats_mv ON CLUSTER 'cluster'
TO signoz_traces.stage_stats_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.stage'] AS stage,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    avgState(CAST(durationNano / 1000000, 'Float64')) AS avg_duration,
    quantileState(0.50)(CAST(durationNano / 1000000, 'Float64')) AS duration_p50,
    quantileState(0.90)(CAST(durationNano / 1000000, 'Float64')) AS duration_p90,
    quantileState(0.95)(CAST(durationNano / 1000000, 'Float64')) AS duration_p95,
    quantileState(0.99)(CAST(durationNano / 1000000, 'Float64')) AS duration_p99,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE attributes_string['game.stage'] IN (
    'login_flow', 'init_to_login', 'login_start_to_login_end',
    'resource_flow', 'init_to_startable', 'init_to_playable', 'startable_to_downloaded'
)
AND durationNano > 0
    AND durationNano < 900000000000  -- 15 分鐘上限，排除卡死頁面污染 p99
GROUP BY time_bucket, environment, service_name, stage, operator_id, country_iso_code, region_name;
"
```

### 回填 30 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
INSERT INTO signoz_traces.stage_stats_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.stage'] AS stage,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    avgState(CAST(durationNano / 1000000, 'Float64')) AS avg_duration,
    quantileState(0.50)(CAST(durationNano / 1000000, 'Float64')) AS duration_p50,
    quantileState(0.90)(CAST(durationNano / 1000000, 'Float64')) AS duration_p90,
    quantileState(0.95)(CAST(durationNano / 1000000, 'Float64')) AS duration_p95,
    quantileState(0.99)(CAST(durationNano / 1000000, 'Float64')) AS duration_p99,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE attributes_string['game.stage'] IN (
    'login_flow', 'init_to_login', 'login_start_to_login_end',
    'resource_flow', 'init_to_startable', 'init_to_playable', 'startable_to_downloaded'
)
AND durationNano > 0
    AND durationNano < 900000000000  -- 15 分鐘上限，排除卡死頁面污染 p99
AND timestamp >= now() - INTERVAL 30 DAY
AND timestamp < (SELECT metadata_modification_time FROM system.tables WHERE database = 'signoz_traces' AND name = 'stage_stats_mv')
-- ↑ 以 MV 建立時刻為分界防止與 MV 已寫入資料重疊。切勿改用 min(time_bucket)：
-- 行動端會補送數小時前的舊 span，MV 一建立就會寫進舊桶，把 min 拉到過去、回填被攔腰截斷
-- （2026-08-13 user_stats 踩雷：11 小時洞）。晚到 span 若在建 MV 後、回填掃描前入庫會被計兩次：
-- uniq/quantile 狀態合併天然去重不受影響，僅 cnt 極小重複，可忽略。
GROUP BY time_bucket, environment, service_name, stage, operator_id, country_iso_code, region_name
"
```

> 注意：超過熱資料窗（7 天）的回填會從 S3 讀取，跑數分鐘屬正常。
> 邊界桶（MV 建立當下的 5 分鐘桶）只含建立後的 span，最多低估 5 分鐘資料，可忽略。

### SigNoz Dashboard Query — Table

```sql
SELECT
    CASE stage
        WHEN 'login_flow' THEN 'Login'
        WHEN 'init_to_login' THEN ''
        WHEN 'login_start_to_login_end' THEN ''
        WHEN 'resource_flow' THEN 'Resource'
        WHEN 'init_to_startable' THEN ''
        WHEN 'startable_to_downloaded' THEN ''
    END AS Category,
    CASE stage
        WHEN 'login_flow' THEN 'B  login_flow'
        WHEN 'init_to_login' THEN 'B1   init_to_login'
        WHEN 'login_start_to_login_end' THEN 'B2   login_start_to_login_end'
        WHEN 'resource_flow' THEN 'C  resource_flow'
        WHEN 'init_to_startable' THEN 'C1   init_to_startable'
        WHEN 'startable_to_downloaded' THEN 'C2   startable_to_downloaded'
    END AS Stage,
    round(avgMerge(avg_duration), 0) AS `Avg (ms)`,
    round(quantileMerge(0.50)(duration_p50), 0) AS `P50 (ms)`,
    round(quantileMerge(0.95)(duration_p95), 0) AS `P95 (ms)`,
    round(quantileMerge(0.99)(duration_p99), 0) AS `P99 (ms)`,
    countMerge(cnt) AS Count
FROM signoz_traces.stage_stats_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
GROUP BY stage
ORDER BY Stage
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.stage_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.stage_stats_5m ON CLUSTER 'cluster';
"
```

---

## MV 3: stage_avg_5m — 載入階段 Avg Duration (Bar chart)

用途：Bar chart 顯示各 stage 平均載入時間趨勢
注意：使用 `durationNano`（實際 span 區間），非 `game.stage_duration_ms`（僅前一 stage 差值）

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.stage_avg_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    stage LowCardinality(String),
    operator_id LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    avg_duration AggregateFunction(avg, Float64),
    cnt AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, stage, operator_id, country_iso_code, region_name, time_bucket)
TTL time_bucket + INTERVAL 15 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.stage_avg_mv ON CLUSTER 'cluster'
TO signoz_traces.stage_avg_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    name AS stage,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    avgState(CAST(durationNano / 1000000, 'Float64')) AS avg_duration,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name IN ('login_flow', 'init_to_login', 'login_start_to_login_end',
               'resource_flow', 'init_to_startable', 'init_to_playable', 'startable_to_downloaded')
AND durationNano > 0
AND durationNano < 900000000000
GROUP BY time_bucket, environment, service_name, stage, operator_id, country_iso_code, region_name;
"
```

### 回填 5 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
INSERT INTO signoz_traces.stage_avg_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    name AS stage,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    avgState(CAST(durationNano / 1000000, 'Float64')) AS avg_duration,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name IN ('login_flow', 'init_to_login', 'login_start_to_login_end',
               'resource_flow', 'init_to_startable', 'init_to_playable', 'startable_to_downloaded')
AND durationNano > 0
AND durationNano < 900000000000
AND timestamp >= now() - INTERVAL 5 DAY
GROUP BY time_bucket, environment, service_name, stage, operator_id, country_iso_code, region_name
"
```

### SigNoz Dashboard Query — Bar chart

```sql
SELECT
    time_bucket,
    stage,
    round(avgMerge(avg_duration), 2) AS value
FROM signoz_traces.stage_avg_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
GROUP BY time_bucket, stage
ORDER BY time_bucket
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.stage_avg_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.stage_avg_5m ON CLUSTER 'cluster';
"
```

---

## MV 4: name_avg_duration_5m — Span Name Avg Duration

用途：Pie chart 顯示登入/資源載入流程各 span 的平均耗時
使用 `durationNano`（實際 span 區間），上限 15 分鐘（900000000000 nanos）

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.name_avg_duration_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    operator_id LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    span_name LowCardinality(String),
    avg_duration AggregateFunction(avg, UInt64),
    cnt AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, span_name, operator_id, country_iso_code, region_name, time_bucket)
TTL time_bucket + INTERVAL 15 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.name_avg_duration_mv ON CLUSTER 'cluster'
TO signoz_traces.name_avg_duration_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    name AS span_name,
    avgState(durationNano) AS avg_duration,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name IN ('init_to_login', 'login_start_to_login_end',
               'init_to_startable', 'startable_to_downloaded',
               'login_flow', 'resource_flow')
AND durationNano > 0
AND durationNano < 900000000000
GROUP BY time_bucket, environment, service_name, operator_id, country_iso_code, region_name, span_name;
"
```

### 回填 5 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
INSERT INTO signoz_traces.name_avg_duration_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    name AS span_name,
    avgState(durationNano) AS avg_duration,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name IN ('init_to_login', 'login_start_to_login_end',
               'init_to_startable', 'startable_to_downloaded',
               'login_flow', 'resource_flow')
AND durationNano > 0
AND durationNano < 900000000000
AND timestamp >= now() - INTERVAL 5 DAY
GROUP BY time_bucket, environment, service_name, operator_id, country_iso_code, region_name, span_name
"
```

### SigNoz Dashboard Query

**Pie — 登入流程：**

```sql
SELECT
    span_name AS label,
    round(avgMerge(avg_duration) / 1000000, 2) AS __result_0
FROM signoz_traces.name_avg_duration_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND span_name IN ('init_to_login', 'login_start_to_login_end')
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
  AND (position(toString({{.Region_Name}}), '__all__') > 0 OR region_name IN ({{.Region_Name}}))
GROUP BY span_name
ORDER BY __result_0 DESC
```

**Pie — 資源載入流程：**

```sql
SELECT
    span_name AS label,
    round(avgMerge(avg_duration) / 1000000, 2) AS __result_0
FROM signoz_traces.name_avg_duration_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND span_name IN ('init_to_startable', 'startable_to_downloaded')
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
  AND (position(toString({{.Region_Name}}), '__all__') > 0 OR region_name IN ({{.Region_Name}}))
GROUP BY span_name
ORDER BY __result_0 DESC
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.name_avg_duration_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.name_avg_duration_5m ON CLUSTER 'cluster';
"
```

---

## MV 5: user_stats_5m — Unique Users / Members 統計

> **2026-08-13 加欄（v2）**：原 `unique_users` 以 `game.session_id` 去重，實為「場次」口徑
> （session_id 每次載入即更換，2h 實測比真人數膨脹 32%）。新增 `unique_members`：
> `operator_id:member.id` 複合鍵（跨營運商 ID 空間隔離），登入前空 member.id 以 NULL 排除；boot_* span 帶 member 但無 operator_id，故 operator 空值也須排除（否則同人裂成兩鍵、人數翻倍，2026-08-13 實測踩雷）。
> 兩口徑並存：members=人數、users(sessions)=場次。TTL 15→90 天。

用途：Daily Unique Users / by Country / Trend
使用 `uniqState` / `uniqMerge` 預聚合，跨時間桶自動去重（HyperLogLog 近似，誤差 ~1-2%）

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.user_stats_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    operator_id LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    unique_users AggregateFunction(uniq, String),
    unique_members AggregateFunction(uniq, Nullable(String)),
    cnt AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, operator_id, country_iso_code, region_name, time_bucket)
TTL time_bucket + INTERVAL 90 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.user_stats_mv ON CLUSTER 'cluster'
TO signoz_traces.user_stats_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    uniqState(attributes_string['game.session_id']) AS unique_users,
    uniqState(if(attributes_string['member.id'] != '' AND attributes_string['game.operator_id'] != '', concat(attributes_string['game.operator_id'], ':', attributes_string['member.id']), NULL)) AS unique_members,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name != 'create_url'
AND attributes_string['game.session_id'] != ''
GROUP BY time_bucket, environment, service_name, operator_id, country_iso_code, region_name;
"
```

### 回填 30 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
INSERT INTO signoz_traces.user_stats_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    uniqState(attributes_string['game.session_id']) AS unique_users,
    uniqState(if(attributes_string['member.id'] != '' AND attributes_string['game.operator_id'] != '', concat(attributes_string['game.operator_id'], ':', attributes_string['member.id']), NULL)) AS unique_members,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name != 'create_url'
AND attributes_string['game.session_id'] != ''
AND timestamp >= now() - INTERVAL 30 DAY
AND timestamp < (SELECT metadata_modification_time FROM system.tables WHERE database = 'signoz_traces' AND name = 'user_stats_mv')
-- ↑ 以 MV 建立時刻為分界防止與 MV 已寫入資料重疊。切勿改用 min(time_bucket)：
-- 行動端會補送數小時前的舊 span，MV 一建立就會寫進舊桶，把 min 拉到過去、回填被攔腰截斷
-- （2026-08-13 user_stats 踩雷：11 小時洞）。晚到 span 若在建 MV 後、回填掃描前入庫會被計兩次：
-- uniq/quantile 狀態合併天然去重不受影響，僅 cnt 極小重複，可忽略。
GROUP BY time_bucket, environment, service_name, operator_id, country_iso_code, region_name
"
```

### SigNoz Dashboard Query

**Daily Unique Users (Value)：**

```sql
SELECT
    uniqMerge(unique_users) AS __result_0
FROM signoz_traces.user_stats_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
  AND (position(toString({{.Region_Name}}), '__all__') > 0 OR region_name IN ({{.Region_Name}}))
```

**Daily Unique Users by Country (Pie)：**

```sql
SELECT
    country_iso_code AS label,
    uniqMerge(unique_users) AS __result_0
FROM signoz_traces.user_stats_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
  AND (position(toString({{.Region_Name}}), '__all__') > 0 OR region_name IN ({{.Region_Name}}))
GROUP BY country_iso_code
ORDER BY __result_0 DESC
```

**Daily Unique Users Trend (Bar/Line)：**

```sql
SELECT
    toStartOfInterval(time_bucket, INTERVAL 1 HOUR) AS t,
    uniqMerge(unique_users) AS value
FROM signoz_traces.user_stats_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Operator_id}}), '__all__') > 0
       OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
  AND (position(toString({{.Region_Name}}), '__all__') > 0 OR region_name IN ({{.Region_Name}}))
GROUP BY t
ORDER BY t
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.user_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.user_stats_5m ON CLUSTER 'cluster';
"
```

---

## Operator Dictionary

映射 operator UUID 到營運商名稱，用於 Dashboard `$Operator_id` 下拉選單。
每日自動從後端 API 刷新一次。

### 建立

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
CREATE DICTIONARY IF NOT EXISTS signoz_traces.operators ON CLUSTER 'cluster'
(
    operator_id String,
    operator_name String
)
PRIMARY KEY operator_id
SOURCE(HTTP(
    URL 'http://dal-prod.5gfafa.com:8080/api/v1/operators'
    FORMAT 'JSONEachRow'
))
LAYOUT(COMPLEX_KEY_HASHED())
LIFETIME(86400)
"
```

### 驗證

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
SELECT * FROM signoz_traces.operators LIMIT 5
"
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
DROP DICTIONARY IF EXISTS signoz_traces.operators ON CLUSTER 'cluster'
"
```

---

## SigNoz ClickHouse Query 注意事項

### 變數格式

SigNoz dashboard 變數在 ClickHouse Query 中展開為陣列格式 `['value1', 'value2']`，使用 `IN` 時**不需要加括號**：

```sql
-- 正確
AND service_name IN {{.Game}}

-- 錯誤（會變成 IN (['value'])，語法錯誤）
AND service_name IN ({{.Game}})
```

### ALL 選項處理

選 ALL 時變數展開為 `'__all__'`，需要特殊處理跳過 filter：

```sql
AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
```

### Operator_id 變數處理

Operator_id 下拉顯示名稱但需要查 dictionary 取得 UUID：

```sql
AND (position(toString({{.Operator_id}}), '__all__') > 0
     OR operator_id IN (SELECT operator_id FROM signoz_traces.operators WHERE operator_name IN ({{.Operator_id}})))
```

### Pie chart 數值欄位

Pie chart 需要數值欄位命名為 `__result_0`：

```sql
SELECT category AS label, sum(value) AS __result_0 FROM ...
```

### Bar chart 時間欄位

Bar chart 使用 ClickHouse 原生 DateTime 欄位，**不需要轉成 unix timestamp**：

```sql
SELECT time_bucket, stage, avgMerge(avg_duration) AS value FROM ...
```

### 時間範圍變數

使用 `{{.start_datetime}}` 和 `{{.end_datetime}}`，配合 `toStartOfFiveMinutes()` 對齊 5 分鐘粒度。
加上 `least({{.end_datetime}}, now())` 過濾未來時間戳（部分裝置時鐘不準）：

```sql
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= least({{.end_datetime}}, now())
```

### 環境欄位

使用 `resources_string['deployment.environment']`（NOT `attributes_string`）

### ClickHouse 連線

kubectl exec 時加 `--host 127.0.0.1` 避免 DNS 解析問題：

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "..."
```

### MV 重建注意

INSERT 不會取代既有資料，只會追加。重建 MV 時若條件改變，需先 TRUNCATE TABLE 再重新 INSERT。

---

## 全部刪除（重建用）

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.spin_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.spin_stats_5m ON CLUSTER 'cluster';
DROP VIEW IF EXISTS signoz_traces.stage_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.stage_stats_5m ON CLUSTER 'cluster';
DROP VIEW IF EXISTS signoz_traces.stage_avg_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.stage_avg_5m ON CLUSTER 'cluster';
DROP VIEW IF EXISTS signoz_traces.name_avg_duration_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.name_avg_duration_5m ON CLUSTER 'cluster';
DROP VIEW IF EXISTS signoz_traces.user_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.user_stats_5m ON CLUSTER 'cluster';
DROP DICTIONARY IF EXISTS signoz_traces.operators ON CLUSTER 'cluster';
"
```

---

## 查看現有 MV 狀態

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
SELECT name, engine FROM system.tables
WHERE database = 'signoz_traces'
AND engine LIKE '%Aggregating%'
ORDER BY name
"

kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
SELECT table, count() AS rows, formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE database = 'signoz_traces'
AND table IN ('spin_stats_5m', 'stage_stats_5m', 'stage_avg_5m', 'name_avg_duration_5m', 'user_stats_5m')
AND active
GROUP BY table
ORDER BY table
"

kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
SELECT name, value FROM system.metrics
WHERE name IN ('NonAbortedMergeFailures', 'TotalMergeFailures', 'Merge')
"
```

---

## MV 6: session_funnel_5m — Session 里程碑漏斗

用途：Session Funnel 表 — 進站 → 可玩(startable) → 登入完成 → 首次下注(spin) 的達成數與流失率。
**里程碑按依附關係排序，非時間順序**：EarlyLogin 讓登入與資源下載平行，但「session 最終有沒有達成某里程碑」
是集合成員資格，與時間重疊無關。讀圖注意：選取範圍尾端的 session 可能尚未走完漏斗（例如剛進站還沒 spin），
短窗（<1h）末端有天然低估，看整天以上最準。
注意：cnt 欄在 2026-08-13 以前的桶曾因回填重跑而重複計數（uniq 欄不受影響），此欄目前無消費者，如未來要用請先重灌。
s_playable 依 `game.login_done`（tracing-api 2026-08-13 起於 startable span 附加登入狀態快照）=「按鈕亮起且登入已完成」，
排除假進度計時器觸發的殭屍 session；同樣只從 utils 部署日起累計。
s_spin2~s_spin10 依 `spin.seq`（tracing-api 2026-08-13 起自計序號，base 端上限 10 轉）去重，
**只從 utils 部署日起累計**——歷史 spin span 無 seq，回填無法重建（要重建需 per-session 排序，30 天 ≈ 7 億 span，不值得）。

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.session_funnel_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    operator_id LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    s_arrived AggregateFunction(uniq, String),
    s_startable AggregateFunction(uniq, Nullable(String)),
    s_playable AggregateFunction(uniq, Nullable(String)),
    s_login AggregateFunction(uniq, Nullable(String)),
    s_spin AggregateFunction(uniq, Nullable(String)),
    s_spin2 AggregateFunction(uniq, Nullable(String)),
    s_spin3 AggregateFunction(uniq, Nullable(String)),
    s_spin4 AggregateFunction(uniq, Nullable(String)),
    s_spin5 AggregateFunction(uniq, Nullable(String)),
    s_spin6 AggregateFunction(uniq, Nullable(String)),
    s_spin7 AggregateFunction(uniq, Nullable(String)),
    s_spin8 AggregateFunction(uniq, Nullable(String)),
    s_spin9 AggregateFunction(uniq, Nullable(String)),
    s_spin10 AggregateFunction(uniq, Nullable(String)),
    cnt AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, operator_id, country_iso_code, region_name, time_bucket)
TTL time_bucket + INTERVAL 90 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.session_funnel_mv ON CLUSTER 'cluster'
TO signoz_traces.session_funnel_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    uniqState(attributes_string['game.session_id']) AS s_arrived,
    uniqState(if(name = 'init_to_startable', attributes_string['game.session_id'], NULL)) AS s_startable,
    uniqState(if(name = 'init_to_startable' AND attributes_bool['game.login_done'], attributes_string['game.session_id'], NULL)) AS s_playable,
    uniqState(if(name = 'login_start_to_login_end', attributes_string['game.session_id'], NULL)) AS s_login,
    uniqState(if(name = 'spin', attributes_string['game.session_id'], NULL)) AS s_spin,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 2, attributes_string['game.session_id'], NULL)) AS s_spin2,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 3, attributes_string['game.session_id'], NULL)) AS s_spin3,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 4, attributes_string['game.session_id'], NULL)) AS s_spin4,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 5, attributes_string['game.session_id'], NULL)) AS s_spin5,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 6, attributes_string['game.session_id'], NULL)) AS s_spin6,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 7, attributes_string['game.session_id'], NULL)) AS s_spin7,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 8, attributes_string['game.session_id'], NULL)) AS s_spin8,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 9, attributes_string['game.session_id'], NULL)) AS s_spin9,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 10, attributes_string['game.session_id'], NULL)) AS s_spin10,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE attributes_string['game.session_id'] != ''
AND name IN ('create_url_to_init', 'init_to_login', 'login_flow', 'login_start_to_login_end', 'init_to_startable', 'spin')
GROUP BY time_bucket, environment, service_name, operator_id, country_iso_code, region_name;
"
```

### 回填 30 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
INSERT INTO signoz_traces.session_funnel_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    uniqState(attributes_string['game.session_id']) AS s_arrived,
    uniqState(if(name = 'init_to_startable', attributes_string['game.session_id'], NULL)) AS s_startable,
    uniqState(if(name = 'init_to_startable' AND attributes_bool['game.login_done'], attributes_string['game.session_id'], NULL)) AS s_playable,
    uniqState(if(name = 'login_start_to_login_end', attributes_string['game.session_id'], NULL)) AS s_login,
    uniqState(if(name = 'spin', attributes_string['game.session_id'], NULL)) AS s_spin,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 2, attributes_string['game.session_id'], NULL)) AS s_spin2,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 3, attributes_string['game.session_id'], NULL)) AS s_spin3,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 4, attributes_string['game.session_id'], NULL)) AS s_spin4,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 5, attributes_string['game.session_id'], NULL)) AS s_spin5,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 6, attributes_string['game.session_id'], NULL)) AS s_spin6,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 7, attributes_string['game.session_id'], NULL)) AS s_spin7,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 8, attributes_string['game.session_id'], NULL)) AS s_spin8,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 9, attributes_string['game.session_id'], NULL)) AS s_spin9,
    uniqState(if(name = 'spin' AND attributes_number['spin.seq'] = 10, attributes_string['game.session_id'], NULL)) AS s_spin10,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE attributes_string['game.session_id'] != ''
AND name IN ('create_url_to_init', 'init_to_login', 'login_flow', 'login_start_to_login_end', 'init_to_startable', 'spin')
AND timestamp >= now() - INTERVAL 30 DAY
AND timestamp < (SELECT metadata_modification_time FROM system.tables WHERE database = 'signoz_traces' AND name = 'session_funnel_mv')
-- ↑ 以 MV 建立時刻為分界，勿改用 min(time_bucket)（晚到 span 會把 min 拉到過去、回填被截斷）
GROUP BY time_bucket, environment, service_name, operator_id, country_iso_code, region_name
"
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
DROP TABLE IF EXISTS signoz_traces.session_funnel_mv ON CLUSTER 'cluster' SYNC;
DROP TABLE IF EXISTS signoz_traces.session_funnel_5m ON CLUSTER 'cluster' SYNC;
"
```

## MV 7: session_created_5m — 後端 create_url（Session Funnel 第 0 列）

用途：Session Funnel 表最上面一列「00. 建立連結 (create_url)」，當 100% 基準；到「01. 進站 (init)」的差就是
「營運商拿到 URL 但前端從未 init」的流失（2026-09-09 prod 近 6h 實測約 16%）。
後端在 create_url span 帶的 `game.session_id` 就是塞進 URL 給前端沿用的那個，與前端 span 同一 ID 空間
（6h 內 create_url 848k、create_url_to_init 713k、聯集 861k），所以能接成一條漏斗。

設計取捨（為什麼不是在 session_funnel_5m 加欄位）：
- create_url 由營運商伺服器呼叫，`geo.*` 是伺服器位置（100% SG）不是玩家，放進帶 geo 維度的表只會讓 Country/Region 篩選出負流失，所以獨立一張表、不存 geo。
- 只放 uniq 狀態，沒有 cnt：回填與 MV 重疊、重跑都不會重複計數；既有 session_funnel_mv 一行不動，壞了 DROP 兩張表就還原。
- 表格 SQL 用 `greatest(建立連結, 進站)` 當分母：歷史沒回填時第 0 列為 0、自動退回以進站為 100%，第 1 列流失顯示 0，看到這個就是資料覆蓋問題不是玩家行為。
- **第 0 列與 Country/Region 篩選**（2026-09-16 修正）：本表沒有玩家國家，直接比會出現「全部國家的 create_url」vs「該國的 init」= 18000 vs 300 的假流失。現行做法：篩 **Region** → 第 0 列歸零標「不適用」；篩 **Country** → 改用營運商主要國家歸屬（見下方 Dictionary 2）。原本以為 `greatest()` 會自動處理是錯的——它只在 c0 < a 時退回，篩國家時 c0 反而更大。
- 要讓 create_url 能按玩家國家看，唯一的路是後端在 create_url span 帶上營運商 launch request 裡的玩家 IP / 國家（如果 API 有帶），MV 7 再加 country 維度；沒 init 的 session 沒有任何前端 span，無法事後推回國家。
- 注意 create_url 不等於玩家有點：大廳預產 URL、重試、機器人都算在第 0 列。

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.session_created_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    operator_id LowCardinality(String),
    s_created AggregateFunction(uniq, String)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, operator_id, time_bucket)
TTL time_bucket + INTERVAL 90 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.session_created_mv ON CLUSTER 'cluster'
TO signoz_traces.session_created_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.operator_id'] AS operator_id,
    uniqState(attributes_string['game.session_id']) AS s_created
FROM signoz_traces.signoz_index_v3
WHERE name = 'create_url' AND attributes_string['game.session_id'] != ''
GROUP BY time_bucket, environment, service_name, operator_id;
"
```

### 回填（一天一刀，先 3 天熱層再補 S3 冷層）

```bash
# 從今天往回 N 天；熱層 3 天每刀幾十秒，冷層（S3）每刀可能數分鐘，建議流量低谷跑
for i in $(seq 0 29); do D=$(date -u -v-${i}d +%F 2>/dev/null || date -u -d "-${i} day" +%F); echo "== $D"
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
INSERT INTO signoz_traces.session_created_5m
SELECT toStartOfFiveMinutes(timestamp) AS time_bucket,
       resources_string['deployment.environment'] AS environment,
       serviceName AS service_name,
       attributes_string['game.operator_id'] AS operator_id,
       uniqState(attributes_string['game.session_id']) AS s_created
FROM signoz_traces.signoz_index_v3
WHERE name = 'create_url' AND attributes_string['game.session_id'] != ''
  AND timestamp >= toDateTime('$D 00:00:00') AND timestamp < toDateTime('$D 00:00:00') + INTERVAL 1 DAY
  AND ts_bucket_start >= toUnixTimestamp(toDateTime('$D 00:00:00')) - 1800
  AND ts_bucket_start <  toUnixTimestamp(toDateTime('$D 00:00:00') + INTERVAL 1 DAY)
  AND timestamp < (SELECT metadata_modification_time FROM system.tables WHERE database = 'signoz_traces' AND name = 'session_created_mv')
GROUP BY time_bucket, environment, service_name, operator_id
SETTINGS max_execution_time = 1800
"; done
```
uniq 狀態重疊無害，即使某天重跑也不會重複計數（跟 MV 6 的 cnt 不同）。

### 驗證

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --query "
SELECT toDate(time_bucket) AS d, uniqMerge(s_created) AS created
FROM signoz_traces.session_created_5m WHERE environment = 'prod' GROUP BY d ORDER BY d"
# 對照：同日 session_funnel_5m 的 uniqMerge(s_arrived)，created 應略大於 arrived
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --host 127.0.0.1 --multiquery --query "
DROP TABLE IF EXISTS signoz_traces.session_created_mv ON CLUSTER 'cluster' SYNC;
DROP TABLE IF EXISTS signoz_traces.session_created_5m ON CLUSTER 'cluster' SYNC;
"
```

---

## Dictionary 2: operator_country — 營運商主要國家（create_url 的國家代理）

用途：Session Funnel 第 0 列（create_url）沒有玩家國家（營運商伺服器呼叫，GeoIP 全是 SG 機房）。篩 Country 時改用
「營運商的主要國家」歸屬：每家營運商近 7 天前端 session 的 GeoIP 取最多的國家與佔比，存成 dictionary，每 24h 每個 replica 各自重算。

量測（2026-09-16，prod 近 3 天 spin，session 去重）：前 30 大營運商全部單一國家、純度 95.4–99.6%，全平台加權 **98%**。
建好後約 1,100 家、**約 88% 可歸屬（share >= 0.75, sessions >= 20），覆蓋 99.8% session**。不可歸屬的多是小流量或真跨國（`IG-W88-CNY` 名帶 CNY 但 68% 在泰國）。

設計取捨：
- Dictionary 而不是 refreshable MV：database 不是 `Replicated` engine，refreshable MV 兩個 replica 各刷一次、往同一張 replicated 表寫兩份，要換 ReplacingMergeTree + FINAL 才收斂。Dictionary 每個 replica 各載一份、無此問題，且 repo 已有 `operators` dictionary 同模式。
- 來源用 `session_funnel_5m`（已是 operator × country 的 session 去重聚合，7 天幾萬列），不掃原始 spin（幾億列、4 天在 S3 冷層）。
- 門檻 0.75 / 20 寫在 funnel query 不寫在 dictionary，調整不用重建。
- 只解 Country，**Region 仍不適用**（市場推不出省份），第 0 列歸零並標示。
- 歸屬條件：`share >= 0.75` **且 `sessions >= 20`**（空國家在分母，平台約 2–3% session 無 GeoIP，0.75 ≈ 有 GeoIP 者的 77%；0.8 會誤刷 `747LIVE-PHP` 這種 79% PH 的單一市場營運商）。空國家留在分母、不參與選主要國家，所以缺口期間 share 自然掉到門檻下→不歸屬，而不是拿殘餘 3 個樣本硬歸屬。來源只算 `environment = 'prod'`（QA 從 TW/SG 打會翻小營運商的主要國家）。
- 視窗錨在整天 `[toStartOfDay(now()) - N DAY, toStartOfDay(now()))`：兩個 replica 各自刷新、時間點不同，錨定後算出同一份，不會 SigNoz 打到哪顆 replica 第 0 列就不同。
- 第 0 列標題會依情況變：正常「依營運商主要市場歸屬」；**低於進站 → 標不適用**；**為 0** → 標「無可歸屬營運商」。標題不寫 98%，那是一次性量測。
- **只對「有自己市場營運商」的國家有意義**（PH/TH/ID/VN/CN/BD…）。玩家散在別國營運商裡的國家算不出來：2026-09-16 AE 有 4,010 個 init，幾乎全來自 `-PHP` 營運商（海灣國家的菲律賓玩家），那些 create_url 全歸在 PH；AE 市場的營運商只有 11 個 create_url。這不是 bug，是 create_url 端根本沒有任何能連到 AE 玩家的資訊。
- 多選國家時只看單一主要國家：50% CN / 45% TW 的營運商選 `['CN','TW']` 也不歸屬。常見再存 top-2。
- 這是近似。真解要後端在 create_url 帶玩家 IP。
- 用 `CREATE OR REPLACE`：改 values 後 `helm upgrade` 會生效（`IF NOT EXISTS` 會靜默不動）。放在 retention ALTER **之後**，ON CLUSTER 若因 replica 不在而 timeout 不會擋住 retention 那條。
- 來源用 `USER 'default' PASSWORD ''`：若 SRE 之後給 default 加密碼，刷新會失敗、`system.dictionaries.last_exception` 會有值、重啟後 lazy load 失敗整個 panel 報錯。runbook 查 `last_exception`。

Funnel query 的 `cr` 子查詢（完整版在 Game Monitor 的 Session Funnel widget）：
```sql
uniqMergeIf(s_created,
  NOT region_filtered AND (NOT country_filtered OR (
    dictGet('signoz_traces.operator_country', 'share', tuple(toString(operator_id))) >= 0.75
    AND dictGet('signoz_traces.operator_country', 'sessions', tuple(toString(operator_id))) >= 20
    AND dictGet('signoz_traces.operator_country', 'country_iso_code', tuple(toString(operator_id))) IN ({{.Country}})
  ))
) AS c0
```
**不要寫 `if(cond, 0, uniqMerge(...))`**：cond 是常數時優化器砍掉聚合分支，整段變非聚合、每列吐一次（2026-09-16 實測 30 萬列 × 10）。

### 建立 / 驗證

DDL 在 `clickhouse-init-chart/templates/configmap.yaml`（Dictionary 2，檔尾），`helm template` 渲染後 `kubectl exec -i ... clickhouse-client -n <` 建立即可；`CREATE OR REPLACE` 重跑無害。
```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
SELECT count() AS operators, countIf(share >= 0.75) AS attributable,
       round(sumIf(sessions, share >= 0.75) / sum(sessions) * 100, 1) AS sessions_covered_pct
FROM signoz_traces.operator_country"
# system.dictionaries 顯示 NOT_LOADED 是 lazy load，第一次 dictGet 才載入，不是錯誤
```

### 驗證「國家流失」是真是假
篩 Country 後第 0→1 列流失若異常，兩邊都改用 operator_id 算一次（不碰 GeoIP）對照：2026-09-16 CN 45% 流失經此驗證為真，
且集中在 WPK-CNY 36%、BBIN-CNY 11.5%、IG-KMSP-CNY 5.6%（大廳預產 URL / 機器人），TSLA-CNY 等正常 82–91%。

### 刪除
```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "DROP DICTIONARY IF EXISTS signoz_traces.operator_country ON CLUSTER 'cluster'"
```

## Retention 管理：signoz_index_v3 熱窗口 3 天／總保留 30 天（2026-08-25 定案）

raw trace 主表的分層保留：本地 3 天 → 搬 S3（volume `s3`／disk `s3_cold`）放到滿 30 天刪除。
背景：PVC 294GB 曾用到 160GB，每日 partition ~15GB，7 天熱窗口是大頭；查詢紀律本來就是
「長期趨勢走 MV、raw 只查近期」，3 天熱窗口對日常驗屍無感。

### 兩條鐵律（違反任一條就是重演 2026-08 的 S3 事故）

1. **`MODIFY TTL` 是整組覆蓋，不是改其中一條**——move 與 delete 必須在同一句 ALTER 裡重述。
   前科：S3 搬遷時 TTL 只壓了一半，冷資料被殘留的舊刪除線秒清。
2. **SigNoz UI 的 retention 設定頁視為唯讀**——UI 存檔會用它記的值重蓋整組 TTL，
   手工 DDL 會被無聲覆蓋。任何保留期調整一律走 DDL 並更新本文件。

### 已執行的 ALTER

```bash
kubectl exec -n signoz chi-signoz-cluster-0-0-0 -- clickhouse-client --query "
ALTER TABLE signoz_traces.signoz_index_v3 ON CLUSTER cluster
MODIFY TTL
  toDateTime(timestamp) + toIntervalSecond(2592000),
  toDateTime(timestamp) + toIntervalSecond(259200) TO VOLUME 's3'
SETTINGS materialize_ttl_after_modify = 0"
```

- `2592000` 秒 = 30 天刪除（原值不動）；`259200` 秒 = 3 天搬 S3（原為 604800 = 7 天）
- `materialize_ttl_after_modify = 0`：不觸發全表重寫；既有 parts 照舊排程搬、
  新 parts 按 3 天走，約 4 天完全收斂，期間磁碟漸進釋放（110GB → ~45-50GB）

### 驗證（改完立跑，兩個 replica 都要看）

```bash
for pod in chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0; do
  echo "=== $pod"
  kubectl exec -n signoz $pod -- clickhouse-client --query \
    "SELECT engine_full FROM system.tables WHERE database='signoz_traces' AND name='signoz_index_v3' FORMAT TSVRaw" \
    | grep -oE "toIntervalSecond\(2592000\)|toIntervalSecond\(259200\) TO VOLUME '[^']*'"
done
```

兩台都必須同時出現 `2592000`（刪除線）與 `259200 TO VOLUME 's3'`（搬家線），少一條立即修復。

### 收斂進度觀察（partition × disk）

```bash
kubectl exec -n signoz chi-signoz-cluster-0-0-0 -- clickhouse-client --query "
SELECT partition, disk_name, formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE active AND database = 'signoz_traces' AND table = 'signoz_index_v3'
GROUP BY partition, disk_name ORDER BY partition DESC
FORMAT PrettyCompact"
```

正常狀態：`default` 只有最近 3~4 顆 partition，其餘在 `s3_cold`。

### 重建與升版

- **叢集重建**：`signoz_index_v3` 由 SigNoz 自己的 migration 建立，預設 TTL 不是 3 天——
  `clickhouse-init-chart` 的 init.sql 已含本 ALTER（post-install/post-upgrade 自動補、冪等），
  重建後裝完該 chart 即恢復。
- **SigNoz 升版後**：migration 通常不動既有 TTL，但不保證——升版 checklist 加一項：跑上面的驗證指令。

### 附帶：system.* 內部日誌表 TTL（2026-08-25 一併處理）

text_log／query_log 等 system 日誌表無預設 TTL 會無限長大（曾吃到 15GB/台）。已對兩個 replica
各自 truncate ＋ `ALTER TABLE system.<t> MODIFY TTL event_date + INTERVAL 7 DAY`
（system 表不走複製，**必須每台各跑**）。注意：CH 升版若重建這些表，TTL 會歸零，
治本是把 `<ttl>` 寫進 CHI 的 config——尚未做，升版後記得重驗。
