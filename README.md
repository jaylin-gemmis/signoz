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

## Helm Upgrade

升級 SigNoz 後需要重新 apply 自訂的 configmap：

```bash
helm upgrade signoz signoz/signoz -n signoz -f signoz/values.yaml
kubectl apply -f signoz/otel-collector.yaml
kubectl rollout restart deployment/signoz-otel-collector -n signoz
```
