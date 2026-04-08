# ClickHouse Materialized Views for SigNoz Dashboard

## Overview

將 SigNoz traces 原始資料預聚合成 MV，加速 dashboard 查詢。所有 MV 使用 5 分鐘粒度，TTL 15 天。

---

## MV 1: spin_stats_5m — Spin 金額統計

用途：按國家/幣別統計 spin bet 總額（Pie chart）

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.spin_stats_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    currency LowCardinality(String),
    total_bet_amount AggregateFunction(sum, Float64),
    spin_count AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, country_iso_code, region_name, currency, time_bucket)
TTL time_bucket + INTERVAL 15 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.spin_stats_mv ON CLUSTER 'cluster'
TO signoz_traces.spin_stats_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    attributes_string['spin.currency'] AS currency,
    sumState(attributes_number['spin.bet_amount']) AS total_bet_amount,
    countState() AS spin_count
FROM signoz_traces.signoz_index_v3
WHERE name = 'spin'
GROUP BY time_bucket, environment, service_name, country_iso_code, region_name, currency;
"
```

### 回填 5 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
INSERT INTO signoz_traces.spin_stats_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    attributes_string['spin.currency'] AS currency,
    sumState(attributes_number['spin.bet_amount']) AS total_bet_amount,
    countState() AS spin_count
FROM signoz_traces.signoz_index_v3
WHERE name = 'spin'
  AND timestamp >= now() - INTERVAL 5 DAY
GROUP BY time_bucket, environment, service_name, country_iso_code, region_name, currency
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
  AND time_bucket <= {{.end_datetime}}
  AND environment IN {{.Environment}}
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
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
  AND time_bucket <= {{.end_datetime}}
  AND environment IN {{.Environment}}
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
GROUP BY label
ORDER BY __result_0 DESC
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.spin_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.spin_stats_5m ON CLUSTER 'cluster';
"
```

---

## MV 2: stage_stats_5m — 載入階段 P50/P95/P99

用途：Table 顯示各 stage 的 P50/P95/P99 延遲

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.stage_stats_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    stage LowCardinality(String),
    duration_p50 AggregateFunction(quantile(0.50), Float64),
    duration_p95 AggregateFunction(quantile(0.95), Float64),
    duration_p99 AggregateFunction(quantile(0.99), Float64),
    cnt AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, stage, time_bucket)
TTL time_bucket + INTERVAL 15 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.stage_stats_mv ON CLUSTER 'cluster'
TO signoz_traces.stage_stats_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.stage'] AS stage,
    quantileState(0.50)(
        if(attributes_number['game.stage_duration_ms'] > 0,
           attributes_number['game.stage_duration_ms'],
           durationNano / 1000000)
    ) AS duration_p50,
    quantileState(0.95)(
        if(attributes_number['game.stage_duration_ms'] > 0,
           attributes_number['game.stage_duration_ms'],
           durationNano / 1000000)
    ) AS duration_p95,
    quantileState(0.99)(
        if(attributes_number['game.stage_duration_ms'] > 0,
           attributes_number['game.stage_duration_ms'],
           durationNano / 1000000)
    ) AS duration_p99,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE attributes_string['game.stage'] IN (
    'create_url_to_init', 'login_flow', 'init_to_login',
    'login_start_to_login_end', 'resource_flow',
    'init_to_startable', 'startable_to_downloaded'
)
AND if(attributes_number['game.stage_duration_ms'] > 0,
       attributes_number['game.stage_duration_ms'],
       durationNano / 1000000) > 0
AND if(attributes_number['game.stage_duration_ms'] > 0,
       attributes_number['game.stage_duration_ms'],
       durationNano / 1000000) < 300000
GROUP BY time_bucket, environment, service_name, stage;
"
```

### 回填 5 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
INSERT INTO signoz_traces.stage_stats_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.stage'] AS stage,
    quantileState(0.50)(
        if(attributes_number['game.stage_duration_ms'] > 0,
           attributes_number['game.stage_duration_ms'],
           durationNano / 1000000)
    ) AS duration_p50,
    quantileState(0.95)(
        if(attributes_number['game.stage_duration_ms'] > 0,
           attributes_number['game.stage_duration_ms'],
           durationNano / 1000000)
    ) AS duration_p95,
    quantileState(0.99)(
        if(attributes_number['game.stage_duration_ms'] > 0,
           attributes_number['game.stage_duration_ms'],
           durationNano / 1000000)
    ) AS duration_p99,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE attributes_string['game.stage'] IN (
    'create_url_to_init', 'login_flow', 'init_to_login',
    'login_start_to_login_end', 'resource_flow',
    'init_to_startable', 'startable_to_downloaded'
)
AND if(attributes_number['game.stage_duration_ms'] > 0,
       attributes_number['game.stage_duration_ms'],
       durationNano / 1000000) > 0
AND if(attributes_number['game.stage_duration_ms'] > 0,
       attributes_number['game.stage_duration_ms'],
       durationNano / 1000000) < 300000
AND timestamp >= now() - INTERVAL 5 DAY
GROUP BY time_bucket, environment, service_name, stage
"
```

### SigNoz Dashboard Query — Table

```sql
SELECT
    CASE stage
        WHEN 'create_url_to_init' THEN ''
        WHEN 'login_flow' THEN 'Login'
        WHEN 'init_to_login' THEN ''
        WHEN 'login_start_to_login_end' THEN ''
        WHEN 'resource_flow' THEN 'Resource'
        WHEN 'init_to_startable' THEN ''
        WHEN 'startable_to_downloaded' THEN ''
    END AS Category,
    CASE stage
        WHEN 'create_url_to_init' THEN 'A  create_url_to_init'
        WHEN 'login_flow' THEN 'B  login_flow'
        WHEN 'init_to_login' THEN 'B1   init_to_login'
        WHEN 'login_start_to_login_end' THEN 'B2   login_start_to_login_end'
        WHEN 'resource_flow' THEN 'C  resource_flow'
        WHEN 'init_to_startable' THEN 'C1   init_to_startable'
        WHEN 'startable_to_downloaded' THEN 'C2   startable_to_downloaded'
    END AS Stage,
    round(quantileMerge(0.50)(duration_p50), 0) AS `P50 (ms)`,
    round(quantileMerge(0.95)(duration_p95), 0) AS `P95 (ms)`,
    round(quantileMerge(0.99)(duration_p99), 0) AS `P99 (ms)`,
    countMerge(cnt) AS Count
FROM signoz_traces.stage_stats_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= {{.end_datetime}}
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
GROUP BY stage
ORDER BY Stage
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.stage_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.stage_stats_5m ON CLUSTER 'cluster';
"
```

---

## MV 3: stage_avg_5m — 載入階段 Avg Duration (Bar chart)

用途：Bar chart 顯示各 stage 平均載入時間趨勢

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.stage_avg_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    stage LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    avg_duration AggregateFunction(avg, Float64),
    cnt AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, stage, country_iso_code, region_name, time_bucket)
TTL time_bucket + INTERVAL 15 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.stage_avg_mv ON CLUSTER 'cluster'
TO signoz_traces.stage_avg_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.stage'] AS stage,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    avgState(attributes_number['game.stage_duration_ms']) AS avg_duration,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name IN ('login_flow', 'init_to_login', 'login_start_to_login_end',
               'resource_flow', 'init_to_startable', 'startable_to_downloaded')
AND attributes_number['game.stage_duration_ms'] > 0
AND attributes_number['game.stage_duration_ms'] < 30000
GROUP BY time_bucket, environment, service_name, stage, country_iso_code, region_name;
"
```

### 回填 5 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
INSERT INTO signoz_traces.stage_avg_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['game.stage'] AS stage,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    avgState(attributes_number['game.stage_duration_ms']) AS avg_duration,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name IN ('login_flow', 'init_to_login', 'login_start_to_login_end',
               'resource_flow', 'init_to_startable', 'startable_to_downloaded')
AND attributes_number['game.stage_duration_ms'] > 0
AND attributes_number['game.stage_duration_ms'] < 30000
AND timestamp >= now() - INTERVAL 5 DAY
GROUP BY time_bucket, environment, service_name, stage, country_iso_code, region_name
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
  AND time_bucket <= {{.end_datetime}}
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
GROUP BY time_bucket, stage
ORDER BY time_bucket
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.stage_avg_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.stage_avg_5m ON CLUSTER 'cluster';
"
```

---

## MV 4: session_p50_5m — 總載入時間 P50

用途：Pie chart 顯示整體 game session 的 P50 載入時間

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.session_p50_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    duration_p50 AggregateFunction(quantile(0.50), Float64)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, country_iso_code, region_name, time_bucket)
TTL time_bucket + INTERVAL 15 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.session_p50_mv ON CLUSTER 'cluster'
TO signoz_traces.session_p50_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    quantileState(0.50)(attributes_number['game.total_duration_ms']) AS duration_p50
FROM signoz_traces.signoz_index_v3
WHERE name = 'game_session'
GROUP BY time_bucket, environment, service_name, country_iso_code, region_name;
"
```

### 回填 5 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
INSERT INTO signoz_traces.session_p50_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    quantileState(0.50)(attributes_number['game.total_duration_ms']) AS duration_p50
FROM signoz_traces.signoz_index_v3
WHERE name = 'game_session'
  AND timestamp >= now() - INTERVAL 5 DAY
GROUP BY time_bucket, environment, service_name, country_iso_code, region_name
"
```

### SigNoz Dashboard Query — Pie

```sql
SELECT
    'p50' AS label,
    round(quantileMerge(0.50)(duration_p50), 2) AS __result_0
FROM signoz_traces.session_p50_5m
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= {{.end_datetime}}
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
  AND (position(toString({{.Region_Name}}), '__all__') > 0 OR region_name IN ({{.Region_Name}}))
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.session_p50_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.session_p50_5m ON CLUSTER 'cluster';
"
```

---

## MV 5: name_avg_duration_5m — Span Name Avg Duration

用途：Pie chart 顯示登入/資源載入流程各 span 的平均耗時

### 建表 + MV

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
CREATE TABLE IF NOT EXISTS signoz_traces.name_avg_duration_5m ON CLUSTER 'cluster' (
    time_bucket DateTime,
    environment LowCardinality(String),
    service_name LowCardinality(String),
    country_iso_code LowCardinality(String),
    region_name LowCardinality(String),
    span_name LowCardinality(String),
    avg_duration AggregateFunction(avg, UInt64),
    cnt AggregateFunction(count)
) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
PARTITION BY toDate(time_bucket)
ORDER BY (environment, service_name, span_name, country_iso_code, region_name, time_bucket)
TTL time_bucket + INTERVAL 15 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS signoz_traces.name_avg_duration_mv ON CLUSTER 'cluster'
TO signoz_traces.name_avg_duration_5m
AS SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    name AS span_name,
    avgState(durationNano) AS avg_duration,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name IN ('create_url_to_init', 'init_to_login', 'login_start_to_login_end',
               'init_to_startable', 'startable_to_downloaded')
AND durationNano < 30000000000
GROUP BY time_bucket, environment, service_name, country_iso_code, region_name, span_name;
"
```

### 回填 5 天歷史資料

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
INSERT INTO signoz_traces.name_avg_duration_5m
SELECT
    toStartOfFiveMinutes(timestamp) AS time_bucket,
    resources_string['deployment.environment'] AS environment,
    serviceName AS service_name,
    attributes_string['geo.country_iso_code'] AS country_iso_code,
    attributes_string['geo.region_name'] AS region_name,
    name AS span_name,
    avgState(durationNano) AS avg_duration,
    countState() AS cnt
FROM signoz_traces.signoz_index_v3
WHERE name IN ('create_url_to_init', 'init_to_login', 'login_start_to_login_end',
               'init_to_startable', 'startable_to_downloaded')
AND durationNano < 30000000000
AND timestamp >= now() - INTERVAL 5 DAY
GROUP BY time_bucket, environment, service_name, country_iso_code, region_name, span_name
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
  AND time_bucket <= {{.end_datetime}}
  AND span_name IN ('create_url_to_init', 'init_to_login', 'login_start_to_login_end')
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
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
  AND time_bucket <= {{.end_datetime}}
  AND span_name IN ('create_url_to_init', 'init_to_startable', 'startable_to_downloaded')
  AND (position(toString({{.Environment}}), '__all__') > 0 OR environment IN {{.Environment}})
  AND (position(toString({{.Game}}), '__all__') > 0 OR service_name IN ({{.Game}}))
  AND (position(toString({{.Country}}), '__all__') > 0 OR country_iso_code IN ({{.Country}}))
  AND (position(toString({{.Region_Name}}), '__all__') > 0 OR region_name IN ({{.Region_Name}}))
GROUP BY span_name
ORDER BY __result_0 DESC
```

### 刪除

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.name_avg_duration_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.name_avg_duration_5m ON CLUSTER 'cluster';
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

使用 `{{.start_datetime}}` 和 `{{.end_datetime}}`，配合 `toStartOfFiveMinutes()` 對齊 5 分鐘粒度：

```sql
WHERE time_bucket >= toStartOfFiveMinutes({{.start_datetime}})
  AND time_bucket <= {{.end_datetime}}
```

---

## 全部刪除（重建用）

```bash
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --multiquery --query "
DROP VIEW IF EXISTS signoz_traces.spin_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.spin_stats_5m ON CLUSTER 'cluster';
DROP VIEW IF EXISTS signoz_traces.stage_stats_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.stage_stats_5m ON CLUSTER 'cluster';
DROP VIEW IF EXISTS signoz_traces.stage_avg_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.stage_avg_5m ON CLUSTER 'cluster';
DROP VIEW IF EXISTS signoz_traces.session_p50_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.session_p50_5m ON CLUSTER 'cluster';
DROP VIEW IF EXISTS signoz_traces.name_avg_duration_mv ON CLUSTER 'cluster';
DROP TABLE IF EXISTS signoz_traces.name_avg_duration_5m ON CLUSTER 'cluster';
"
```

---

## 查看現有 MV 狀態

```bash
# 列出所有 MV
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
SELECT name, engine FROM system.tables
WHERE database = 'signoz_traces'
AND engine LIKE '%Aggregating%'
ORDER BY name
"

# 查看各 MV 資料量
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
SELECT table, count() AS rows, formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE database = 'signoz_traces'
AND table IN ('spin_stats_5m', 'stage_stats_5m', 'stage_avg_5m', 'session_p50_5m', 'name_avg_duration_5m')
AND active
GROUP BY table
ORDER BY table
"

# 查看 merge 失敗狀態
kubectl exec chi-signoz-cluster-0-0-0 -n signoz -- clickhouse-client --query "
SELECT name, value FROM system.metrics
WHERE name IN ('NonAbortedMergeFailures', 'TotalMergeFailures', 'MergeParts', 'Merge')
"
```
