# SigNoz Deployment Guide

## Architecture

```
Frontend/Services
    |
    v (OTLP HTTP/gRPC)
OTel Gateway (x2)
    |
    v (Kafka Producer)
Kafka (使用外部現有的 Kafka)
    |
    v (Kafka Consumer)
OTel Collector (x2)
    |
    v (ClickHouse Native)
ClickHouse (x2 replicas, 1 shard)
    |
ZooKeeper (x3) -- replica 同步協調
```

## Prerequisites - Operators

在部署 CRD 資源之前，需要先安裝以下 Operators：

### 1. ZooKeeper Operator (Pravega)

```bash
helm repo add pravega https://charts.pravega.io
helm install zookeeper-operator pravega/zookeeper-operator --version 0.2.15 -n signoz --create-namespace
```

### 2. ClickHouse Operator (Altinity)

```bash
helm repo add altinity https://altinity.github.io/clickhouse-operator
helm install clickhouse-operator altinity/altinity-clickhouse-operator -n signoz
```

### 3. SigNoz Helm Repo

```bash
helm repo add signoz https://charts.signoz.io
helm repo update
```

## Deployment Steps

### Step 1: Create Namespace

```bash
kubectl create namespace signoz
```

### Step 2: Deploy ZooKeeper

```bash
kubectl apply -f CRD/zookeeper.yaml
```

等待 3 個 pod 都 Running：

```bash
kubectl get pods -n signoz -w | grep zookeeper
```

**EKS 遷移注意**：

- 修改 `storageClassName: local-path` 為 EKS 的 StorageClass（如 `gp3`）
- nodeAffinity 的 label 要配合 EKS 的 node label

### Step 3: Deploy ClickHouse

```bash
kubectl apply -f CRD/clickhouse.yaml
```

等待 2 個 pod 都 Running：

```bash
kubectl get pods -n signoz -w | grep chi-signoz
```

**EKS 遷移注意**：

- 修改 `storageClassName: local-path` 為 EKS 的 StorageClass
- `max_server_memory_usage` 目前設為 10 GiB，EKS 建議調為 12 GiB（修改 `CRD/clickhouse.yaml` 中的值為 `12884901888`）

### Step 4: Create Kafka Topics

> Kafka 使用現有的外部 Kafka cluster，不需要自行部署。
> 請 Kafka 管理者建立以下 Topics：

```bash
kafka-topics.sh --bootstrap-server <KAFKA_BOOTSTRAP>:9092 --create --topic signoz-traces --partitions 6 --replication-factor 2
kafka-topics.sh --bootstrap-server <KAFKA_BOOTSTRAP>:9092 --create --topic signoz-logs --partitions 4 --replication-factor 2
kafka-topics.sh --bootstrap-server <KAFKA_BOOTSTRAP>:9092 --create --topic signoz-metrics --partitions 2 --replication-factor 2
```

確認 Kafka 的 `message.max.bytes` 至少為 `5242880`（5 MiB）。

### Step 5: Update Kafka Connection

部署前需將以下兩個檔案中的 Kafka 地址改為實際的 bootstrap 地址：

**`otel-gateway/configmap.yaml`** — 所有 `brokers` 欄位：

```yaml
brokers:
  - <KAFKA_BOOTSTRAP_ADDRESS>:9092
```

**`signoz/otel-collector.yaml`** — 所有 `brokers` 欄位：

```yaml
brokers:
  - <KAFKA_BOOTSTRAP_ADDRESS>:9092
```

### Step 6: Deploy SigNoz (Helm)

```bash
helm install signoz signoz/signoz -n signoz -f signoz/values.yaml
```

等待 signoz-0 Running：

```bash
kubectl get pods -n signoz -w | grep signoz-0
```

### Step 7: Apply OTel Collector ConfigMap

覆蓋 Helm 產生的預設 configmap：

```bash
kubectl apply -f signoz/otel-collector.yaml
kubectl rollout restart deployment/signoz-otel-collector -n signoz
```

> **Important**: 每次 `helm upgrade` 後都需要重新 apply 這份 configmap。

### Step 8: Deploy OTel Gateway

```bash
kubectl apply -f otel-gateway/configmap.yaml
kubectl apply -f otel-gateway/deployment.yaml
kubectl apply -f otel-gateway/service.yaml
# ConfigMap 以 volume 掛載，collector 不會 hot-reload，且 deployment 沒有 checksum annotation：
# 之後任何一次改 configmap 都必須跟著 restart 才會生效。
kubectl rollout restart deployment/otel-gateway -n signoz
```

### Step 9: Deploy Ingress & Services

```bash
kubectl apply -f signoz/service.yaml
kubectl apply -f signoz/ingress.yaml
kubectl apply -f signoz/rate-limit.yaml
```

**EKS 遷移注意**：

- `ingress.yaml` 的 annotations 需配合 EKS 的 Ingress Controller（如 AWS ALB）
- `rate-limit.yaml` 是 Traefik Middleware，如 EKS 用其他 Ingress Controller 需替換
- `service.yaml` 的 NodePort 在 EKS 可能需改為 ClusterIP

## Resource Summary

| Component      | Replicas | CPU Req | CPU Limit | Mem Req | Mem Limit |
| -------------- | -------- | ------- | --------- | ------- | --------- |
| ClickHouse     | 2        | 2.5     | 5         | 9 GiB   | 18 GiB    |
| ZooKeeper      | 3        | 200m    | 500m      | 512 MiB | 1 GiB     |
| SigNoz (Query) | 1        | 500m    | 2         | 3 GiB   | 5 GiB     |
| OTel Collector | 2        | -       | -         | -       | -         |
| OTel Gateway   | 2        | 500m    | 1         | 1 GiB   | 2 GiB     |

**總需求（不含 Kafka）：~12 CPU / ~35 GiB Memory**

## Key Settings

| Setting                                   | Value                            | Description                                 |
| ----------------------------------------- | -------------------------------- | ------------------------------------------- |
| ClickHouse `max_server_memory_usage`      | 10 GiB（已寫入 clickhouse.yaml） | 限制 ClickHouse 記憶體上限                  |
| Gateway `batch.send_batch_size`           | 5000                             | 控制單次 Kafka message 大小，避免超過 5 MiB |
| Kafka `message.max.bytes`                 | 5 MiB                            | 需請 Kafka 管理者確認此設定                 |
| SigNoz `schemaMigrator.enableReplication` | true                             | ClickHouse 多副本必須開啟                   |
| ClickHouse `memory_worker_use_cgroup`     | 0（已寫入 clickhouse.yaml）      | 25.5 預設讀 cgroup 會把 page cache 算成自己的用量，帳本頂到上限後 OvercommitTracker 亂砍 query；改讀 RSS。健康檢查：`MemoryTracking` 應接近 `MemoryResident` |

## Helm Upgrade

升級 SigNoz 後需要重新 apply 自訂的 configmap：

```bash
helm upgrade signoz signoz/signoz -n signoz -f signoz/values.yaml
kubectl apply -f signoz/otel-collector.yaml
kubectl rollout restart deployment/signoz-otel-collector -n signoz
```

## BI Parquet Export（`bi-export-chart/`）

每天把 `signoz_traces.signoz_index_v3` 前一天（**台北日**）的 span 原樣轉成 Parquet 寫到
`s3://signoz-format-data/traces/`，BI 自己拉、自己清洗。不聚合、不篩 service。

**路徑契約**（Hive 分區，Spark/Athena 直接認）：

```
traces/dt=YYYY-MM-DD/hour=HH/data.parquet   # 24 個，HH 是台北小時
traces/dt=YYYY-MM-DD/_SUCCESS               # 24 小時列數全核對過才寫；JSON manifest（export_date、timezone、total_rows、hour_rows、exported_at）
```

檔內欄位刻意不叫 `dt`/`hour`：那是路徑上的 Hive 分區欄，ClickHouse 寫檔時會把同名欄位拿掉，Spark 讀時也會撞名。
匯出是 **T+1 04:00 的快照**：span 會零星晚到十幾小時（2026-09-10 實測同一天兩次匯出差 62 列 / 8,880 萬），快照之後才到的不會補進去。

**保留期**：S3 上只留 **7 天**（bucket lifecycle，`bi-export-chart/s3-lifecycle.json`，由 SRE 套用）；S3 是轉運站不是檔案庫。
7 天內 BI 可自行重拉，7–27 天內可用下方 backfill 從 ClickHouse 重新匯出，超過 27 天兩邊都沒有 raw。

BI 端規則：**只讀有 `_SUCCESS` 的 `dt=`**。欄位清單與型別轉換的理由寫在 `bi-export-chart/templates/configmap.yaml` 的 `SELECT_COLUMNS` 註解。
時區注意：路徑的 `dt=`/`hour=` 是**台北時間**，但檔內 `timestamp` 欄位是 **UTC 瞬間**（Parquet `TIMESTAMP(MICROS, UTC)`），BI 算小時要先轉時區，否則會跟路徑對不上。

**排程**：`0 20 * * *` UTC = 台北 04:00，是全天流量低谷（2026-09 實測約 160 萬 span/小時，高峰 1/4），距台北日界 4 小時給晚到資料落地。
每小時一支 query 依序跑（`max_threads=4`、`max_memory_usage=4GiB`；實測最重一小時 14.5 秒 / 1.42 GiB），一天約 1 億列、跑 3–5 分鐘、10–20 GiB Parquet。
開跑前會檢查 ingest 是否積壓（最新 span 距今 > 15 分鐘就拒跑）、日期是否在今天之前且不超過 27 天（TTL 邊界會讓台北日缺前幾小時）。

**權限**：`INSERT INTO FUNCTION s3()` 在 ClickHouse **server** 裡執行，憑證是 ClickHouse pod 的 SA `signoz-s3-reader`（IRSA `signoz-irsa-role`）；
export pod 本身不需要 SA。2026-09-09 實測不用改 CRD 就吃到 IRSA。role 上的 inline policy `signoz-format-data-write` 給了
`PutObject / AbortMultipartUpload / GetObject / ListBucket`，**刻意沒給 Delete**：冪等靠同路徑覆寫。

```bash
# 部署 / 更新
helm upgrade --install bi-export ./bi-export-chart -n signoz

# 手動觸發一次（匯出昨天）。Job 一週後自動清（ttlSecondsAfterFinished）
kubectl -n signoz create job --from=cronjob/bi-traces-export bi-traces-export-manual-$(date +%s)
kubectl -n signoz logs -f job/<上面的 job 名>

# 回補歷史：產生一個 Indexed Job，日期依序跑，不會同時開多個 pod 打 ClickHouse。
# - 請在流量低谷（UTC 20–22 = 台北 04–06）執行，並避開 20:00 的排程本身
# - 超過 27 天拒絕；3 天以上在 S3 冷層會慢很多，超時可加 --set export.queryMaxSeconds=3600
# - Job 不可變：同一組日期要重跑得先 kubectl delete job bi-traces-export-backfill-...
# - 重跑已成功的日期前先通知 BI：role 不能刪檔，重寫期間舊的 _SUCCESS 仍在
helm template bi-export ./bi-export-chart -n signoz -s templates/backfill-job.yaml \
  --set backfill.dates='{2026-09-01,2026-09-02}' | kubectl apply -f -
```

**壞掉時看哪裡**：`kubectl -n signoz get jobs | grep bi-traces-export` 看最近幾次成功/失敗，`kubectl logs` 有每小時列數與耗時；
S3 上少了哪天的 `_SUCCESS` 就是哪天沒送成。exit code：1 = 某小時匯出/核對失敗、2 = 日期不合法、3 = ingest 積壓（等 pipeline 追上後手動觸發即可）。
`concurrencyPolicy: Forbid` + `startingDeadlineSeconds: 3600`：如果 04:00 那次卡超過一小時，當天就不補跑。
目前沒有接告警，BI 那邊抓不到 `_SUCCESS` 是唯一訊號；若有 kube-state-metrics，可加
`time() - kube_cronjob_status_last_successful_time{cronjob="bi-traces-export"} > 26*3600`。

## SigNoz Dashboard 備份 / 還原（`signoz/dashboards/`）

Dashboard 只存在 SigNoz 的 SQLite 裡，改壞了沒有 git 可以退。改之前先備份，改完存一份結果：

```bash
# 備份（存的是 API 回傳的 data 物件，可直接拿來 put）
./signoz/dashboards/dashboard-api.sh get <dashboard-uuid> signoz/dashboards/<name>.<date>.before-<改動>.json
# 還原 / 套用
./signoz/dashboards/dashboard-api.sh put <dashboard-uuid> signoz/dashboards/<name>.<date>.before-<改動>.json
```

憑證讀環境變數 `SIGNOZ_URL` / `SIGNOZ_API_KEY`，沒有就讀 `~/.claude.json` 裡 signoz MCP server 的 env。
`<dashboard-uuid>` 以網址列為準；備份檔內嵌的 `id` / `key` 是匯入時留下的舊 metadata，跟真正的 uuid 不同，不要拿它還原。
不要用 MCP 的 `signoz_update_dashboard` 改既有 dashboard：它的 schema 會拒掉 widget 的
`lineInterpolation` / `spanGaps` / `fillMode` 等欄位，剝掉後既有折線圖會從 spline 變直線；REST PUT 整份 data 則完整保留。

| Dashboard | UUID | 備份 |
|---|---|---|
| Game Monitor | `019eab85-c93f-71c5-a5df-a92a6e4c91de` | `game-monitor.2026-09-09.before-retention.json`（加留存率面板前）/ `.after-retention.json`（加完）/ `game-monitor.2026-09-10.after-create-url.json`（漏斗表加 create_url 第 0 列，目前線上版） |

2026-09-09 加的留存率面板：Session Funnel 表格下方 3 個 value tile（進站→可玩、可玩→第 1 轉、第 1 轉→第 10 轉）
與「Session 留存率趨勢」折線圖（各節點佔進站 %，桶寬隨時間窗調整、最小 1 小時；看相對變化用，跨桶 session 會壓低後段節點的絕對值），
表格「流失 vs 前一列 (%)」欄 >10 標紅、<1 綠字。資料源都是 `session_funnel_5m`，五個變數的篩選條件與表格逐字相同。

2026-09-10 漏斗表改以後端 `create_url` 為 100%（第 0 列「建立連結」，拿掉第 4 轉騰位），資料源多一張 `session_created_5m`（MV 7，見 `clickhouse-mv.md`）。
回填用 `signoz/dashboards/backfill-session-created.sh <從幾天前> <到幾天前>`；`session-created-check.sql` 對照每日 created / arrived；`session-funnel-v2.test.sql` 是把變數代成 ALL 的漏斗 SQL，可直接餵 clickhouse-client 驗證。
