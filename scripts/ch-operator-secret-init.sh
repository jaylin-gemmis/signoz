#!/usr/bin/env bash
# 新 cluster 安裝 Altinity operator「之前」，先建它連 ClickHouse 用的帳密 Secret（clickhouse_operator 帳號，有全部權限）。
#   sre-internal-eks/clickhouse-operator-values.yaml 設了 secret.create=false：不讓 chart 用寫死的預設密碼 clickhouse_operator_password，
#   改由這支產生 32 字元隨機密碼，經 stdin 用 kubectl create 寫入（不印、不落地、不進 git；不用 apply，避免明文進 last-applied annotation）。
#   operator 只在啟動時讀一次，並把密碼的 sha256 寫進 ClickHouse 的 users 設定；密碼不用另外保存。
#   Secret 名稱要等於 operator 設定的 clickhouse.access.secret.name（chart 預設＝fullname＝clickhouse-operator）。
# 已存在就不動，但會檢查內容：username 要是 clickhouse_operator、password 16 字元以上且不是預設值。
#   operator 只有 username、password 兩個都讀到才用 Secret，否則「靜默」退回預設密碼（0.27.1／0.27.4 type_configuration_chop.go），所以內容不對一律中止。
# 換密碼：scripts/ch-operator-password-rotate.sh 目前只支援舊 cluster（寫死 NS=signoz、舊 deployment 名稱、沒帶 --context），新 cluster 不要用它。
# 用法：KCTX=<context> NS=sre-clickhouse bash scripts/ch-operator-secret-init.sh
set -u
: "${NS:?要指定 NS（operator 所在 namespace，例如 sre-clickhouse）}"
S=${SECRET:-clickhouse-operator}
kubectl() { command kubectl ${KCTX:+--context "$KCTX"} "$@"; }
KC="kubectl${KCTX:+ --context $(printf %q "$KCTX")}"   # 印給人照抄的指令也要帶 context
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT

if kubectl -n "$NS" get secret "$S" >/dev/null 2>"$T/err"; then
  # 讀內容只存雜湊與長度，不把密碼放進變數
  ub=$(kubectl -n "$NS" get secret "$S" -o jsonpath='{.data.username}') || { echo "讀 Secret ${NS}/${S} 失敗"; exit 1; }
  pb=$(kubectl -n "$NS" get secret "$S" -o jsonpath='{.data.password}') || { echo "讀 Secret ${NS}/${S} 失敗"; exit 1; }
  u=$(printf %s "$ub" | base64 -d)
  n=$(printf %s "$pb" | base64 -d | wc -c | tr -d ' ')
  cur=$(printf %s "$pb" | base64 -d | shasum -a 256 | cut -d' ' -f1)
  unset pb
  fix="（operator 還沒裝：${KC} -n ${NS} delete secret ${S} 後重跑本腳本；已裝：先停下來，不要直接改）"
  # 比對原始位元組（operator 直接用 Secret 的 bytes；$(...) 會吃掉結尾換行，比對解碼後的字串會漏掉 "clickhouse_operator\n"）
  [[ $ub == "$(printf %s clickhouse_operator | base64)" ]] || { echo "Secret ${NS}/${S} 已存在，但 username 是「${u}」（或帶了換行／空白），不是 clickhouse_operator ${fix}"; exit 1; }
  [[ $n -ge 16 ]] || { echo "Secret ${NS}/${S} 已存在，但 password 長度 ${n}（缺少或太短；operator 會退回預設密碼）${fix}"; exit 1; }
  [[ $cur != "$(printf %s clickhouse_operator_password | shasum -a 256 | cut -d' ' -f1)" ]] || { echo "Secret ${NS}/${S} 已存在，但密碼是 helm 預設值 ${fix}"; exit 1; }
  echo "Secret ${NS}/${S} 已存在且內容正確（username clickhouse_operator、password 長度 ${n}），不覆蓋"; exit 0
fi
grep -q -i NotFound "$T/err" || { echo "讀 Secret 失敗（不是不存在）：$(head -c 200 "$T/err")"; exit 1; }

pw=$(LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 32)
[[ ${#pw} == 32 ]] || { echo "產生隨機密碼失敗"; exit 1; }
printf '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"%s","namespace":"%s","labels":{"app.kubernetes.io/part-of":"signoz-clickhouse-users"}},"type":"Opaque","stringData":{"username":"clickhouse_operator","password":"%s"}}' "$S" "$NS" "$pw" \
  | kubectl create -f - >/dev/null || { unset pw; echo "建立 Secret ${NS}/${S} 失敗"; exit 1; }
unset pw
n=$(kubectl -n "$NS" get secret "$S" -o jsonpath='{.data.password}' | base64 -d | wc -c | tr -d ' ')
[[ $n == 32 ]] && echo "已建立 Secret ${NS}/${S}（username clickhouse_operator、password 長度 32）" || { echo "建立後讀回長度 ${n}，不對"; exit 1; }
