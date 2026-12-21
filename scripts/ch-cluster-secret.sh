#!/usr/bin/env bash
# 建立 ClickHouse cluster secret（replica 互轉認證用，CRD/clickhouse.yaml clusters[0].secret.valueFrom 引用）。
#   k8s Secret clickhouse-cluster-secret，key secret：48 字元隨機英數；不印出、不進 git、不需要備份（丟了就重建，代價是滾動重啟一次）。
#   除了 Secret，ClickHouse 會把它展開寫進 pod 內 preprocessed_configs/config.xml（PV 上）；SQL 讀不到。用 create（stdin）寫入，不用 apply——apply 會把明文存進 last-applied annotation。
# 已存在就不動：換值要讓兩顆同時換（中間會有一顆用舊值、一顆用新值互連失敗），要換時另外規劃。
# 必須在 CHI 引用它「之前」建好：CHI 先引用而 Secret 不存在，重啟的 pod 會卡在 CreateContainerConfigError。
# 用法：bash scripts/ch-cluster-secret.sh                    舊 cluster（目前 kubectl context、namespace signoz）
#       KCTX=<context> NS=sre-clickhouse bash scripts/ch-cluster-secret.sh   新 cluster（sre-internal-eks）：Secret 要跟 CHI 同一個 namespace
set -u
NS=${NS:-signoz}
S=clickhouse-cluster-secret
# KCTX 有值就每個 kubectl 都帶 --context（不切換使用者的目前 context）
kubectl() { command kubectl ${KCTX:+--context "$KCTX"} "$@"; }

if kubectl -n $NS get secret $S >/dev/null 2>&1; then
  n=$(kubectl -n $NS get secret $S -o jsonpath='{.data.secret}' | base64 -d | wc -c | tr -d ' ')
  [[ $n == 48 ]] && { echo "Secret ${S} 已存在（secret 長度 48），不覆蓋"; exit 0; }
  echo "Secret ${S} 已存在但 secret 長度是 ${n:-0}（應為 48）：CHI 引用它會讓 pod 起不來或用到弱 secret，先確認再手動處理"; exit 1
fi
v=$(LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 48)
[[ ${#v} == 48 ]] || { echo "產生隨機值失敗"; exit 1; }
printf '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"%s","namespace":"%s","labels":{"app.kubernetes.io/part-of":"signoz-clickhouse-users"}},"type":"Opaque","stringData":{"secret":"%s"}}' "$S" "$NS" "$v" \
  | kubectl create -f - >/dev/null || { unset v; echo "建立 Secret ${S} 失敗"; exit 1; }
unset v
n=$(kubectl -n $NS get secret $S -o jsonpath='{.data.secret}' | base64 -d | wc -c | tr -d ' ')
[[ $n == 48 ]] && echo "已建立 Secret ${S}（secret 長度 48）" || { echo "建立後讀回長度 ${n}，不對"; exit 1; }
