#!/usr/bin/env bash
# 唯讀：SigNoz 周邊「關聯服務」的入侵後檢查。11/07 攻擊者用 ClickHouse Kafka 引擎讀過公司 topic（CDC、msg-center、backstage log、^.*），
# 又能偽造 SigNoz 管理員 token（讀得到 SSO 設定），並經 kafka-ui 打 backstage。這支看這些服務端有沒有被留東西、被讀走多少。
#   I1. Kafka（全公司共用，只讀不改）：在 namespace signoz 開一個暫時的 Kafka 工具 pod（用 broker 同版映像，跑完自動刪），
#       列 consumer group（攻擊者的 probe-* 還在不在、讀到哪個 offset）、各 topic 被讀的範圍、topic 動態設定（retention 被改小？）、
#       Strimzi CR（KafkaTopic／KafkaUser／KafkaConnector…）11/07 後新建的、Kafka Connect 上的 connector 清單（只列名稱與類別）
#       ※ probe-* 的 offset 在 group 變空後約 7 天（offsets.retention.minutes 預設）會被 Kafka 清掉，越早跑越好。
#   I2. SSO：SigNoz 自己收到的 log 裡，有沒有打過管理 API（/api/v1/domains、/pats、/invite、/user、/channels、/rules）的紀錄
#       （SSO 設定與 client secret 的檢查在 scripts/signoz-db-inspect.sh）
#   I3. GeoIP 與 S3：geoip 檔的所有版本、bucket 版本控管；signoz 的 IRSA 角色能不能寫這些 bucket（IAM 模擬，不實際寫）
#   I4. operator 字典（dal-prod.5gfafa.com:8080）：字典目前狀態與筆數；11/01 起 ClickHouse 對公司內部主機發過的 url() 請求
# 不改任何東西（I1 只建立／刪除自己的暫時 pod）。輸出遮掉長字串與密碼，存到 $OUT。
# 用法：bash scripts/signoz-sweep-integrations.sh        SKIP_KAFKA=yes 可跳過 I1
set -u
export KUBECTL_REMOTE_COMMAND_WEBSOCKETS=false
NS=signoz
KNS=${KNS:-kafka}
BOOT=${BOOT:-kafka-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092}
PROFILE=${PROFILE:-186-mfa}
REGION=${REGION:-ap-southeast-1}
SINCE=${SINCE:-2026-11-01}
START_ISO=${START_ISO:-2026-11-07T05:00:00Z}
# 攻擊者讀過的 topic（證據 text_log：i3357_k*／i3385_k* 的 Kafka 引擎表）
TOPICS=${TOPICS:-"signoz-logs-v1 midgard-cdc log.prod.backstage-api dal_prod_cluster valhalla-cdc valhalla-cdc-dev valhalla-jackpot-cdc msg-center-events"}
GEO_BUCKET=${GEO_BUCKET:-john-sre-openobserve-data-186048966175}
BUCKETS=${BUCKETS:-"$GEO_BUCKET signoz-data-clickhouse signoz-format-data"}
OUT=${OUT:-$HOME/incident-2026-11-07-evidence/sweep-integrations-$(date -u +%Y%m%dT%H%M%SZ).txt}
MASK="$(cd "$(dirname "$0")" && pwd)/mask-secrets.pl"   # 共用遮罩：密碼／token／長亂碼
A="aws --profile $PROFILE --region $REGION"
KPOD=kafka-ro-$(date +%s)
T=$(mktemp -d)
cleanup() { kubectl -n $NS delete pod "$KPOD" --ignore-not-found --wait=false >/dev/null 2>&1; rm -rf "$T"; }
trap cleanup EXIT
ch() { kubectl -n $NS exec chi-signoz-cluster-0-0-0 -c clickhouse -- clickhouse-client --max_execution_time 300 "$@"; }
kx() { kubectl -n $NS exec "$KPOD" -- sh -c "$1" 2>&1; }

kafka_section() {
  echo "=== I1a. Strimzi 資源：${START_ISO} 之後新建的（KafkaTopic／KafkaUser／KafkaConnect／KafkaConnector／MirrorMaker2／Bridge）"
  for k in kafkatopics kafkausers kafkaconnects kafkaconnectors kafkamirrormaker2s kafkabridges kafkarebalances; do
    kubectl get "$k" -A -o jsonpath='{range .items[*]}{.metadata.creationTimestamp}{"  "}{.kind}{"  "}{.metadata.namespace}{"/"}{.metadata.name}{"\n"}{end}' 2>/dev/null | awk -v s="$START_ISO" '$1 >= s'
  done
  echo "--- Kafka 叢集的 listener 與認證（plain 無認證 = 叢集內任何 pod 都能讀寫任何 topic）"
  kubectl -n "$KNS" get kafka -o jsonpath='{range .items[*]}{.metadata.name}{" version="}{.spec.kafka.version}{"\n"}{range .spec.kafka.listeners[*]}{"  "}{.name}{":"}{.port}{" type="}{.type}{" tls="}{.tls}{" auth="}{.authentication.type}{"\n"}{end}{" authorization="}{.spec.kafka.authorization.type}{"\n"}{end}' 2>&1

  img=$(kubectl -n "$KNS" get pod -l strimzi.io/kind=Kafka -o jsonpath='{.items[0].spec.containers[0].image}' 2>/dev/null)
  [[ -n $img ]] || { echo "找不到 Kafka broker 映像（namespace ${KNS}），略過 I1b 之後"; return; }
  echo; echo "--- 開暫時工具 pod ${KPOD}（映像 ${img}，唯讀查詢，結束自動刪除）"
  kubectl -n $NS run "$KPOD" --image="$img" --restart=Never --labels=app=kafka-readonly-check \
    --overrides='{"spec":{"automountServiceAccountToken":false,"activeDeadlineSeconds":1800,"containers":[{"name":"'"$KPOD"'","image":"'"$img"'","command":["sleep","1800"],"env":[{"name":"KAFKA_HEAP_OPTS","value":"-Xms64m -Xmx384m"}],"resources":{"requests":{"cpu":"100m","memory":"512Mi"},"limits":{"memory":"768Mi"}}}]}}' >/dev/null || return
  kubectl -n $NS wait pod "$KPOD" --for=condition=Ready --timeout=180s >/dev/null || { kubectl -n $NS describe pod "$KPOD" | tail -10; return; }
  B=/opt/kafka/bin

  echo; echo "=== I1b. 所有 consumer group 與狀態（看有沒有不認識的；probe-* 是攻擊者的）"
  kx "$B/kafka-consumer-groups.sh --bootstrap-server $BOOT --list --state 2>/dev/null" | sort -k1,1

  echo; echo "=== I1c. 攻擊者 group 的 offset（CURRENT-OFFSET＝讀到哪；搭配 I1d 的起點估算被讀走幾筆）"
  groups=$(kx "$B/kafka-consumer-groups.sh --bootstrap-server $BOOT --list 2>/dev/null" | grep -E '^probe-|^i33[0-9]+' | tr '\n' ' ')
  if [[ -z $groups ]]; then echo "（找不到 probe-* group：可能已過期被清掉，被讀的量只能用 ClickHouse 證據推）"
  else for g in $groups; do echo "--- $g"; kx "$B/kafka-consumer-groups.sh --bootstrap-server $BOOT --describe --group $g --offsets 2>/dev/null" | grep -v -E '^\s*$'; done; fi

  echo; echo "=== I1d. 被讀過的 topic：各 partition 目前最早／最新 offset"
  for t in $TOPICS; do
    echo "--- $t"
    e=$(kx "$B/kafka-get-offsets.sh --bootstrap-server $BOOT --topic $t --time -2 2>/dev/null")
    l=$(kx "$B/kafka-get-offsets.sh --bootstrap-server $BOOT --topic $t --time -1 2>/dev/null")
    join -t: -j1 <(awk -F: '{print $2":"$3}' <<<"$e" | sort) <(awk -F: '{print $2":"$3}' <<<"$l" | sort) | awk -F: '{printf "  p%-3s earliest=%-12s latest=%s\n", $1, $2, $3}'
  done

  echo; echo "=== I1e. 有動態設定的 topic（retention／cleanup 被改小會讓資料提早消失；看有沒有 11/07 才出現的）"
  kx "$B/kafka-configs.sh --bootstrap-server $BOOT --describe --entity-type topics --all 2>/dev/null" \
    | awk '/configs for topic/{t=$(NF-1); next} /DYNAMIC_TOPIC_CONFIG/{sub(/^ +/,""); split($0,a," "); print t"  "a[1]}' | sort -u | head -200
  echo "--- broker 層動態設定（正常：空或已知）"
  kx "$B/kafka-configs.sh --bootstrap-server $BOOT --describe --entity-type brokers --entity-default 2>/dev/null; $B/kafka-configs.sh --bootstrap-server $BOOT --describe --entity-type brokers --all 2>/dev/null" | grep -E 'DYNAMIC_' | sed 's/^ *//' | sort -u | head -40

  echo; echo "=== I1f. Kafka Connect：connector 清單（只列名稱、類別、狀態；設定裡常有資料庫密碼，不印）"
  for svc in $(kubectl get svc -A -o jsonpath='{range .items[*]}{.metadata.namespace}{"/"}{.metadata.name}{"\n"}{end}' | grep -E 'connect-api$|connect$|kafka-connect'); do
    url="http://${svc#*/}.${svc%%/*}.svc.cluster.local:8083/connectors?expand=info&expand=status"
    echo "--- $svc"
    kx "curl -s -m 10 '$url' 2>/dev/null || wget -q -T 10 -O - '$url' 2>/dev/null" > "$T/conn.json"
    python3 -I - "$T/conn.json" <<'PY'
import json, sys
try: d = json.load(open(sys.argv[1]))
except Exception as e: print("  讀不到（", e, "）"); sys.exit()
for name, v in sorted(d.items()):
    cfg = (v.get("info") or {}).get("config", {})
    st = (v.get("status") or {}).get("connector", {}).get("state")
    print(f"  {name:45} {cfg.get('connector.class', '?')[:60]:60} state={st}")
PY
  done
}

main() {
if [[ ${SKIP_KAFKA:-} == yes ]]; then echo "（SKIP_KAFKA=yes，略過 I1）"; else kafka_section; fi

echo; echo "=== I2. SSO／SigNoz 管理 API：${SINCE} 起 SigNoz 收到的 log 裡，打過管理 API 的紀錄（依服務與路徑統計）"
echo "（要有把 HAProxy／ingress 的存取 log 送進 SigNoz 才查得到；0 筆不代表沒發生）"
ch -q "
SELECT resources_string['service.name'] AS svc, extract(body, '(/api/v[0-9]/(?:domains|pats|pat|invite|user|users|channels|rules|orgs|org|apdex|settings|login|getResetPasswordToken|resetPassword|changePassword|service_accounts|roles)[A-Za-z0-9/_-]*)') AS path,
       extract(body, '\\\\b(GET|POST|PUT|PATCH|DELETE)\\\\b') AS method, count() AS n,
       min(fromUnixTimestamp64Nano(timestamp)) AS first, max(fromUnixTimestamp64Nano(timestamp)) AS last
FROM signoz_logs.distributed_logs_v2
WHERE timestamp >= toUnixTimestamp64Nano(toDateTime64('$SINCE', 9)) AND ts_bucket_start >= toUnixTimestamp('$SINCE') - 1800
  AND match(body, '/api/v[0-9]/(domains|pats?|invite|users?|channels|rules|orgs?|service_accounts|roles|getResetPasswordToken|resetPassword|changePassword)')
GROUP BY svc, path, method ORDER BY first LIMIT 100 FORMAT PrettyCompactMonoBlock" 2>&1

echo; echo "=== I3a. GeoIP 檔的所有版本（11/07 之後出現新版本 = 被換過；bucket 沒開版本控管就只看得到最新一版）"
$A s3api get-bucket-versioning --bucket "$GEO_BUCKET" --output text 2>&1
$A s3api list-object-versions --bucket "$GEO_BUCKET" --prefix geoip/ --query 'Versions[].[LastModified,IsLatest,Size,Key]' --output text 2>&1 | sort | tail -20
echo; echo "=== I3b. signoz 的 IRSA 角色能不能寫／刪這些 bucket（IAM 模擬，不會實際寫；allowed = 攻擊者經 ClickHouse s3() 也能寫）"
for arn in $(kubectl -n $NS get sa -o jsonpath='{range .items[*]}{.metadata.annotations.eks\.amazonaws\.com/role-arn}{"\n"}{end}' | sort -u); do
  echo "--- ${arn##*/}"
  for b in $BUCKETS; do
    $A iam simulate-principal-policy --policy-source-arn "$arn" --action-names s3:PutObject s3:DeleteObject s3:GetObject \
      --resource-arns "arn:aws:s3:::$b/*" --query 'EvaluationResults[].[EvalActionName,EvalDecision]' --output text 2>&1 | sed "s#^#  $b  #"
  done
done

echo; echo "=== I4a. operator 字典（dal-prod.5gfafa.com:8080）目前狀態（兩顆）"
for P in chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0; do
  kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client -q "
SELECT hostName() AS host, database, name, status, element_count, formatReadableSize(bytes_allocated) AS size, last_successful_update_time AS last_ok,
       substring(last_exception, 1, 100) AS err FROM system.dictionaries FORMAT PrettyCompactMonoBlock" 2>&1
done
echo; echo "=== I4b. ${SINCE} 起 ClickHouse 對外送出的 url() 請求，依主機與路徑統計（11/07 那批攻擊、BI 匯出、字典以外的都要認）"
ch -q "
SELECT hostName() AS host, extract(query, '(?i)url\\\\s*\\\\(\\\\s*''[a-z]+://(?:[^@/'']*@)?([^/'':]+(?::[0-9]+)?)') AS target,
       extract(query, '(?i)url\\\\s*\\\\(\\\\s*''[a-z]+://[^/'']+(/[^?'']{0,60})') AS path,
       count() AS n, countIf(exception_code = 0) AS ok, min(event_time) AS first, max(event_time) AS last
FROM clusterAllReplicas('cluster', system.query_log)
WHERE event_date >= '$SINCE' AND type != 'QueryStart' AND has(used_table_functions, 'url')
GROUP BY host, target, path ORDER BY first LIMIT 200 FORMAT PrettyCompactMonoBlock" 2>&1
}

umask 077; mkdir -p "$(dirname "$OUT")"
main 2>&1 | perl "$MASK" | tee "$OUT"
echo; echo "完整輸出：$OUT"
