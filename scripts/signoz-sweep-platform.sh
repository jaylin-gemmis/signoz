#!/usr/bin/env bash
# 唯讀：SigNoz 周邊（k8s 物件、helm、EKS audit、IAM）全面掃一次有沒有殘留。ClickHouse 本身看 scripts/signoz-sweep-clickhouse.sh。
#   K1. namespace signoz 所有物件：建立／最後修改時間與修改者（11/07 之後的標 <==）
#   K2. pod：映像與 digest、ephemeral container、特權設定、SA、重啟次數
#   K3. helm release 歷史，與「helm 記錄的 manifest」對「線上實際物件」的差異（被手改或被換掉的）
#   K4. CHI／ZooKeeper 對 repo 的差異（CRD/clickhouse.yaml 尚未套用的允許名單本來就會出現）
#   K5. 叢集層級：admission webhook、綁到 signoz SA 的權限、11/07 後新建的 ClusterRole／Binding、CSR、namespace、節點
#   K6. EKS audit（11/07 起）：誰 exec／改動 namespace signoz、誰讀 signoz 的 secret、從非內網 IP 打 API 的身分
#   K2b. 憑證被偷的節點上有哪些 pod 與 secret（節點身分讀得到 → 視為外洩）
#       節點身分的請求以節點 IP 比對：節點身分的請求若不是從該節點自己的 IP 發出，標 !!（偷到的憑證被拿去用）；被偷 AccessKeyId 的請求；CSR
#   K7. 11/07 起帳號內的 IAM 寫入與 EKS 存取設定變更、signoz IRSA 角色與被偷節點角色的權限
#   K8. ZooKeeper 目前的連線來源；K9. 資料流向：ConfigMap 裡的對外主機、GeoIP 檔與 BI bucket 有沒有被換或多東西
# 不改任何東西；kubectl diff 是 server-side dry-run。輸出遮掉長字串／密碼，存到 $OUT。
# 用法：bash scripts/signoz-sweep-platform.sh       START_ISO=2026-11-07T05:00:00Z   SKIP_AUDIT=yes 可跳過 K6（CloudWatch 查詢較慢）
set -u
NS=signoz
PROFILE=${PROFILE:-186-mfa}
REGION=${REGION:-ap-southeast-1}
CLUSTER=${CLUSTER:-sre-cluster}
GROUP=/aws/eks/$CLUSTER/cluster
START_ISO=${START_ISO:-2026-11-07T05:00:00Z}
# 11/07 kafka-ui 所在、IMDS 憑證被偷的節點與其角色
NODE=${NODE:-ip-10-168-117-196.ap-southeast-1.compute.internal}
NODE_ROLE=${NODE_ROLE:-sre-worker-nodes-eks-node-group-20260521085829688300000003}
# 被偷的 AccessKeyId 見事件報告，不寫進 repo（GitHub secret scanning 會報）；沒帶時 K6e 只查 CSR
STOLEN_KEY=${STOLEN_KEY:-}
REPO=$(cd "$(dirname "$0")/.." && pwd)
OUT=${OUT:-$HOME/incident-2026-11-07-evidence/sweep-platform-$(date -u +%Y%m%dT%H%M%SZ).txt}
MASK="$(cd "$(dirname "$0")" && pwd)/mask-secrets.pl"   # 共用遮罩：密碼／token／長亂碼
A="aws --profile $PROFILE --region $REGION"
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
iso2epoch() { date -u -j -f '%Y-%m-%dT%H:%M:%SZ' "$1" +%s 2>/dev/null || date -u -d "$1" +%s; }

# CloudWatch Logs Insights：$1 查詢字串；$2=mismatch 時只印「節點身分但來源 IP 不是該節點」的列。
# 每列若是 system:node:<節點> 且來源 IP 不是那台節點的 IP，標 !!（偷到的節點憑證從別處使用的特徵）
insights() {
  local qid status
  qid=$($A logs start-query --log-group-name "$GROUP" --start-time "$(iso2epoch "$START_ISO")" --end-time "$(date +%s)" \
        --query-string "$1" --output text --query queryId) || return 1
  for _ in $(seq 1 150); do
    status=$($A logs get-query-results --query-id "$qid" --output text --query status)
    [[ $status == Complete || $status == Failed || $status == Cancelled ]] && break
    sleep 2
  done
  echo "(status: ${status})"
  $A logs get-query-results --query-id "$qid" --output json > "$T/ins.json"
  python3 -I - "$T/ins.json" "$T/nodeips" "${2:-all}" <<'PY2'
import json, re, sys
rows = json.load(open(sys.argv[1])).get("results", [])
ips = {}
for line in open(sys.argv[2]):
    p = line.split()
    if len(p) >= 2: ips.setdefault(p[0], set()).update(p[1:])
shown = bad = 0
for row in rows:
    f = {c["field"]: c["value"] for c in row if c["field"] != "@ptr"}
    u, src = f.get("user.username", ""), f.get("sourceIPs.0", "")
    node = u[len("system:node:"):] if u.startswith("system:node:") else ""
    if node and node not in ips:                   # 節點已被替換：EKS 節點名 ip-a-b-c-d 就是它的私有 IP
        m = re.match(r"ip-(\d+)-(\d+)-(\d+)-(\d+)\.", node)
        if m: ips[node] = {".".join(m.groups())}
    gone = bool(node) and node not in ips
    mism = bool(node) and not gone and bool(src) and src not in ips[node]
    bad += mism
    if sys.argv[3] == "mismatch" and not (mism or gone): continue
    shown += 1
    print(("!! " if mism else "?? " if gone else "   ") + " | ".join(f.values()))
print(f"筆數: {len(rows)}（顯示 {shown}；節點身分來源 IP 不符 {bad} 筆；?? = 節點已不存在、無法比對 IP，請人工確認來源是不是 10.168.x 的節點網段）")
PY2
}

main() {
kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{" "}{range .status.addresses[*]}{.address}{" "}{end}{"\n"}{end}' > "$T/nodeips" 2>/dev/null
echo "=== K1. namespace ${NS} 所有物件（建立／最後修改；<== 表示 ${START_ISO} 之後有動過）"
kubectl -n $NS get all,configmap,secret,serviceaccount,role,rolebinding,networkpolicy,ingress,pvc,cronjob,job,poddisruptionbudget,endpoints -o json > "$T/ns.json" 2>/dev/null
python3 -I - "$T/ns.json" "$START_ISO" <<'PY'
import json, sys
items, since = json.load(open(sys.argv[1]))["items"], sys.argv[2]
rows = []
for o in items:
    m = o["metadata"]
    mf = m.get("managedFields") or []
    last = max(mf, key=lambda f: f.get("time") or "", default={})
    t = last.get("time") or m["creationTimestamp"]
    mgrs = sorted({f"{f.get('manager')}({f.get('operation')})" for f in mf})
    flag = "<==" if max(t, m["creationTimestamp"]) >= since else ""
    rows.append((t, o["kind"], m["name"], m["creationTimestamp"], ",".join(mgrs)[:90], flag))
for t, k, n, c, mg, f in sorted(rows):
    print(f"{f:3} {k:22} {n:55} created={c} last={t} {mg}")
PY

echo; echo "=== K2. pod 明細（映像 digest、ephemeral container、特權、SA）"
kubectl -n $NS get pods -o json > "$T/pods.json"
python3 -I - "$T/pods.json" <<'PY'
import json, sys
for p in json.load(open(sys.argv[1]))["items"]:
    s, st = p["spec"], p["status"]
    cs = {c["name"]: c for c in st.get("containerStatuses", []) + st.get("initContainerStatuses", [])}
    flags = [k for k in ("hostNetwork", "hostPID", "hostIPC") if s.get(k)]
    for c in s.get("initContainers", []) + s.get("containers", []):
        sc = c.get("securityContext") or {}
        if sc.get("privileged"): flags.append(f"privileged:{c['name']}")
    eph = [e["name"] + ":" + e["image"] for e in s.get("ephemeralContainers", [])]
    print(f"--- {p['metadata']['name']}  node={s.get('nodeName')}  sa={s.get('serviceAccountName')}  start={st.get('startTime')}  {' '.join(flags)}")
    if eph: print(f"    !! ephemeral containers（kubectl debug 注入）: {eph}")
    for c in s.get("initContainers", []) + s.get("containers", []):
        x = cs.get(c["name"], {})
        print(f"    {c['name']:22} restarts={x.get('restartCount', '-'):<3} {c['image']}  {x.get('imageID', '').split('@')[-1][:19]}")
PY

echo; echo "=== K2b. 憑證被偷的節點 ${NODE} 上的 pod（節點身分讀得到這些 pod 的 secret 與 SA token → 視為外洩、要輪換）"
kubectl get pods -A --field-selector spec.nodeName="$NODE" -o json > "$T/np.json" 2>/dev/null
python3 -I - "$T/np.json" <<'PY'
import json, sys
for p in json.load(open(sys.argv[1]))["items"]:
    s = p["spec"]; refs = set()
    for v in s.get("volumes", []):
        if v.get("secret"): refs.add(v["secret"]["secretName"])
        for src in (v.get("projected") or {}).get("sources", []):
            if src.get("secret"): refs.add(src["secret"]["name"])
    for c in s.get("initContainers", []) + s.get("containers", []):
        for e in c.get("env", []):
            r = (e.get("valueFrom") or {}).get("secretKeyRef")
            if r: refs.add(r["name"])
        for e in c.get("envFrom", []):
            if e.get("secretRef"): refs.add(e["secretRef"]["name"])
    print(f"{p['metadata']['namespace']}/{p['metadata']['name']}  sa={s.get('serviceAccountName')}  引用={','.join(sorted(refs)) or '-'}")
PY

echo; echo "=== K3. helm release：歷史與線上漂移"
for r in $(helm -n $NS list -a -q 2>/dev/null); do
  echo "--- release ${r}"
  helm -n $NS history "$r" --max 8 2>&1 | sed 's/^/    /'
  helm -n $NS get manifest "$r" > "$T/m.yaml" 2>/dev/null
  kubectl -n $NS diff -f "$T/m.yaml" > "$T/d.txt" 2>&1; rc=$?
  if [[ $rc == 0 ]]; then echo "    線上物件與 helm 紀錄一致"
  elif [[ $rc -gt 1 ]]; then echo "    kubectl diff 失敗："; head -5 "$T/d.txt" | sed 's/^/      /'
  else
    echo "    有差異的物件："; grep -E '^diff -u' "$T/d.txt" | sed -E 's#.*/([^/ ]+)$#      \1#' | sort -u
    echo "    差異內容（前 80 行，metadata 雜訊已濾掉）："
    grep -E '^[-+][^-+]' "$T/d.txt" | grep -v -E '^[-+] *(generation|resourceVersion|uid|creationTimestamp|time|manager|operation|apiVersion|fieldsType|f:|k:|\.:|deployment.kubernetes.io/revision)' | head -80 | sed 's/^/      /'
  fi
done

echo; echo "=== K4. CHI／ZooKeeper 與 repo 的差異（允許名單 files 那段尚未套用，本來就會出現）"
for f in CRD/clickhouse.yaml CRD/zookeeper.yaml; do
  [[ -f $REPO/$f ]] || continue
  echo "--- ${f}"
  kubectl diff -f "$REPO/$f" 2>&1 | grep -E '^[-+][^-+]' | grep -v -E '^[-+] *(generation|resourceVersion|uid|creationTimestamp|time|manager|operation|f:|k:|\.:)' | head -60 | sed 's/^/    /'
done

echo; echo "=== K5. 叢集層級"
echo "--- admission webhook（攔截／改寫 pod 的入口；看有沒有不認識的、或 11/07 後新建的）"
kubectl get mutatingwebhookconfigurations,validatingwebhookconfigurations -o jsonpath='{range .items[*]}{.kind}{"  "}{.metadata.name}{"  created="}{.metadata.creationTimestamp}{"\n"}{end}' 2>&1
echo "--- 綁到 namespace ${NS} 裡 SA 的 ClusterRoleBinding／RoleBinding（任何 namespace）"
kubectl get clusterrolebinding,rolebinding -A -o json > "$T/rb.json" 2>/dev/null
python3 -I - "$T/rb.json" "$NS" <<'PY2'
import json, sys
for b in json.load(open(sys.argv[1]))["items"]:
    m, ref = b["metadata"], b["roleRef"]
    for s in b.get("subjects") or []:
        if s.get("kind") == "ServiceAccount" and s.get("namespace") == sys.argv[2]:
            print(f"{b['kind']} {m.get('namespace', '-')}/{m['name']} -> {ref['kind']}/{ref['name']}  sa={s['name']}  created={m['creationTimestamp']}")
PY2
echo "--- ${START_ISO} 之後新建的 ClusterRole／ClusterRoleBinding／namespace／節點"
for k in clusterrole clusterrolebinding namespace node crd; do
  kubectl get $k -o jsonpath='{range .items[*]}{.metadata.creationTimestamp}{"  "}{.kind}{"  "}{.metadata.name}{"\n"}{end}' 2>/dev/null | awk -v s="$START_ISO" '$1 >= s'
done
echo "--- ${START_ISO} 之後新建的 DaemonSet（每台節點都會跑）"
kubectl get ds -A -o jsonpath='{range .items[*]}{.metadata.creationTimestamp}{"  "}{.metadata.namespace}{"/"}{.metadata.name}{"  "}{.spec.template.spec.containers[*].image}{"\n"}{end}' 2>/dev/null | awk -v s="$START_ISO" '$1 >= s'
echo "--- mirror pod（kubelet 直接起、不經 API 排程；正常：空）"
kubectl get pods -A -o jsonpath='{range .items[*]}{.metadata.annotations.kubernetes\.io/config\.mirror}{"|"}{.metadata.namespace}{"/"}{.metadata.name}{"\n"}{end}' 2>/dev/null | awk -F'|' '$1 != "" {print $2}'
echo "--- 綁給節點身分（system:nodes／system:node:*）的額外權限（EKS 預設只有 eks:node-bootstrapper 之類；看有沒有多的）"
python3 -I - "$T/rb.json" <<'PY2'
import json, sys
for b in json.load(open(sys.argv[1]))["items"]:
    for s in b.get("subjects") or []:
        n = s.get("name", "")
        if n == "system:nodes" or n.startswith("system:node:"):
            m = b["metadata"]
            print(f"{b['kind']} {m.get('namespace', '-')}/{m['name']} -> {b['roleRef']['name']}  subject={n}  created={m['creationTimestamp']}")
PY2
echo "--- 叢集存取入口：EKS access entry 與 aws-auth 裡的 IAM principal（看有沒有不認識的）"
$A eks list-access-entries --cluster-name "$CLUSTER" --query 'accessEntries[]' --output text 2>&1 | tr '\t' '\n'
kubectl -n kube-system get configmap aws-auth -o jsonpath='{.data.mapRoles}{"\n"}{.data.mapUsers}' 2>/dev/null | grep -E 'arn:aws' | sed 's/^ *//' | sort -u
echo "--- CSR（偷到的節點身分可以申請憑證；正常：只有 kubelet 自己的 node-client／serving）"
kubectl get csr -o jsonpath='{range .items[*]}{.metadata.creationTimestamp}{"  "}{.metadata.name}{"  signer="}{.spec.signerName}{"  user="}{.spec.username}{"\n"}{end}' 2>&1 | tail -30
echo "--- namespace ${NS} 的長效 SA token secret（正常：空）"
kubectl -n $NS get secret --field-selector type=kubernetes.io/service-account-token -o jsonpath='{range .items[*]}{.metadata.name}{"  created="}{.metadata.creationTimestamp}{"\n"}{end}' 2>&1

if [[ ${SKIP_AUDIT:-} == yes ]]; then echo; echo "（SKIP_AUDIT=yes，略過 K6 EKS audit）"; else

echo; echo "=== K6a. EKS audit：namespace ${NS} 的 exec／attach／port-forward／debug 與寫入（含節點身分；kubelet 回報 pod 狀態與 event 除外）"
insights 'fields user.username, sourceIPs.0, verb, objectRef.resource, objectRef.subresource, responseStatus.code
| filter objectRef.namespace = "'"$NS"'"
| filter objectRef.subresource in ["exec", "attach", "portforward", "ephemeralcontainers"] or verb in ["create", "update", "patch", "delete", "deletecollection"]
| filter not (objectRef.resource = "events" or objectRef.subresource = "status" or objectRef.resource = "leases")
| filter user.username not like /^system:(kube-controller-manager|kube-scheduler|apiserver)$/ and user.username not like /^system:serviceaccount:kube-system:/
| stats count() as n, min(@timestamp) as first, max(@timestamp) as last by user.username, sourceIPs.0, verb, objectRef.resource, objectRef.subresource, responseStatus.code
| sort first asc | limit 400'
echo; echo "=== K6b. EKS audit：誰讀了 namespace ${NS} 的 secret（含節點身分：kubelet 從自己 IP 讀屬正常，來源不符會標 !!）"
insights 'fields user.username, sourceIPs.0, verb, objectRef.name, responseStatus.code
| filter objectRef.namespace = "'"$NS"'" and objectRef.resource = "secrets" and verb in ["get", "list", "watch"]
| filter user.username not like /^system:(kube-controller-manager|apiserver)$/
| stats count() as n, min(@timestamp) as first, max(@timestamp) as last by user.username, sourceIPs.0, verb, objectRef.name, responseStatus.code
| sort first asc | limit 400'
echo; echo "=== K6c. EKS audit：從非內網 IP 打 API 的身分（辦公室 IP 是我們自己）"
insights 'fields user.username, sourceIPs.0
| filter sourceIPs.0 not like /^10\./ and sourceIPs.0 not like /^172\.(1[6-9]|2[0-9]|3[01])\./ and sourceIPs.0 not like /^192\.168\./ and sourceIPs.0 not like /^127\./
| stats count() as n, min(@timestamp) as first, max(@timestamp) as last by user.username, sourceIPs.0, userAgent
| sort first asc | limit 200'
echo; echo "=== K6d. EKS audit：節點身分從「不是該節點自己的 IP」打 API（偷到的節點憑證從 kafka-ui 或外面用，就會在這；只列不符的）"
insights 'fields user.username, sourceIPs.0, verb, objectRef.resource, objectRef.subresource, responseStatus.code
| filter user.username like /^system:node:/
| stats count() as n, min(@timestamp) as first, max(@timestamp) as last by user.username, sourceIPs.0, verb, objectRef.resource, objectRef.subresource, responseStatus.code
| sort first asc | limit 10000' mismatch
echo; echo "=== K6e. EKS audit：用被偷的那把 AccessKeyId（${STOLEN_KEY}）登入的請求，與所有 CSR 申請"
insights 'fields user.username, sourceIPs.0, verb, objectRef.resource, objectRef.name, responseStatus.code
| filter user.extra.accessKeyId.0 = "'"$STOLEN_KEY"'" or (objectRef.resource = "certificatesigningrequests" and verb = "create")
| stats count() as n, min(@timestamp) as first, max(@timestamp) as last by user.username, sourceIPs.0, verb, objectRef.resource, responseStatus.code
| sort first asc | limit 200'
fi

echo; echo "=== K7a. CloudTrail：${START_ISO} 起帳號內的 IAM 寫入（建帳號／金鑰、改權限、改信任政策）"
# IAM 事件記在 us-east-1；EKS 存取設定記在叢集所在 region
lookup() {  # $1 region $2 event；被限流時重試
  local try
  for try in 1 2 3; do
    aws --profile "$PROFILE" --region "$1" cloudtrail lookup-events --lookup-attributes AttributeKey=EventName,AttributeValue="$2" \
      --start-time "$START_ISO" --max-results 50 --output json > "$T/ct.json" 2> "$T/ct.err" && break
    grep -q -i throttl "$T/ct.err" && { sleep $((try * 3)); continue; }
    echo "$2 查詢失敗：$(head -c 150 "$T/ct.err")"; return
  done
  python3 -I - "$T/ct.json" <<'PY2'
import json, sys
for e in json.load(open(sys.argv[1])).get("Events", []):
    d = json.loads(e["CloudTrailEvent"]); u = d.get("userIdentity", {})
    print(" | ".join([str(e["EventTime"]), d["eventName"], u.get("arn", u.get("type", "")), d.get("sourceIPAddress", ""), d.get("errorCode", "ok"), (d.get("userAgent") or "")[:50]]))
PY2
}
for ev in CreateUser CreateAccessKey CreateLoginProfile UpdateLoginProfile AttachUserPolicy AttachRolePolicy PutUserPolicy PutRolePolicy \
          CreateRole UpdateAssumeRolePolicy CreatePolicyVersion SetDefaultPolicyVersion AddUserToGroup CreateOpenIDConnectProvider; do
  lookup us-east-1 "$ev"
done
for ev in CreateAccessEntry AssociateAccessPolicy UpdateAccessEntry UpdateClusterConfig CreatePodIdentityAssociation UpdateNodegroupConfig CreateNodegroup; do
  lookup "$REGION" "$ev"
done
echo; echo "=== K7b. signoz 用到的 IRSA 角色：信任政策、掛的政策、最後使用"
for sa in $(kubectl -n $NS get sa -o jsonpath='{range .items[*]}{.metadata.annotations.eks\.amazonaws\.com/role-arn}{"\n"}{end}' | sort -u); do
  role=${sa##*/}
  echo "--- ${role}"
  $A iam get-role --role-name "$role" --query '{Created:Role.CreateDate,LastUsed:Role.RoleLastUsed,Trust:Role.AssumeRolePolicyDocument.Statement[].{P:Principal.Federated,C:Condition}}' --output json 2>&1
  $A iam list-attached-role-policies --role-name "$role" --query 'AttachedPolicies[].PolicyName' --output text 2>&1
  $A iam list-role-policies --role-name "$role" --query 'PolicyNames' --output text 2>&1
done
echo; echo "=== K7c. 被偷的節點角色掛了哪些權限（有 SSM／Secrets Manager／S3 寫入就要擴大輪換範圍）"
$A iam list-attached-role-policies --role-name "$NODE_ROLE" --query 'AttachedPolicies[].PolicyName' --output text 2>&1 | tr '\t' '\n'
$A iam list-role-policies --role-name "$NODE_ROLE" --query 'PolicyNames' --output text 2>&1

echo; echo "=== K8. ZooKeeper 目前的連線來源（沒認證；正常：只有兩顆 ClickHouse 的 pod IP）"
for zp in $(kubectl -n $NS get pods -o name 2>/dev/null | grep -E 'zookeeper-[0-9]+$'); do
  echo "--- ${zp#pod/}"
  kubectl -n $NS exec "${zp#pod/}" -- sh -c 'echo cons | nc -w 3 127.0.0.1 2181 2>/dev/null || echo "（cons 指令不可用：4lw 白名單沒開或沒有 nc）"' 2>&1 \
    | grep -o -E '^ */[0-9a-f.:]+|cons 指令不可用.*|.*not (in the )?whitelist.*|.*not executed.*' | sed -E 's#^ */##; s#:[0-9]+$##; s#.*(whitelist|not executed).*#（cons 不在 4lw 白名單，無法列出連線；這不代表沒有連線）#' | sort | uniq -c
done
echo "（對照：$(kubectl -n $NS get pods -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.status.podIP}{" "}{end}' | tr ' ' '\n' | grep -E '^chi-' | tr '\n' ' ')）"

echo; echo "=== K9. 資料會被送去哪裡：namespace ${NS} 的 ConfigMap 裡所有對外主機（正常：ClickHouse、Kafka、S3、公司網域）"
kubectl -n $NS get configmap -o json > "$T/cm.json" 2>/dev/null
python3 -I - "$T/cm.json" <<'PY2'
import json, re, sys
rx = re.compile(r"(?i)(?:https?|tcp|grpc|s3|wss?)://(?:[^@/\s\"']*@)?([A-Za-z0-9.-]+(?::\d+)?)|(?:endpoint|host)\s*:\s*\"?([A-Za-z0-9.-]+(?::\d+)?)|\b([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+:\d{2,5})\b")
for cm in json.load(open(sys.argv[1]))["items"]:
    hosts = set()
    for v in (cm.get("data") or {}).values():
        for g in rx.findall(v): hosts.add(next(x for x in g if x).lower())
        hosts -= {"http", "https", "tcp", "grpc", "s3", "ws", "wss"}
    if hosts: print(f"{cm['metadata']['name']}: {', '.join(sorted(hosts))[:400]}")
PY2
echo "--- otel-gateway 每次啟動都會下載的 GeoIP 檔，最後修改時間（11/07 之後被換過要查）"
aws --profile "$PROFILE" s3api head-object --bucket john-sre-openobserve-data-186048966175 --key geoip/GeoLite2-City.mmdb --query '{LastModified:LastModified,Size:ContentLength,ETag:ETag}' --output json 2>&1
echo "--- BI 匯出 bucket：11/07 起 traces/ 以外的新物件（正常：空）"
aws --profile "$PROFILE" s3api list-objects-v2 --bucket signoz-format-data --query "Contents[?LastModified>='2026-11-07' && !starts_with(Key, 'traces/')].[LastModified,Size,Key]" --output text 2>&1 | head -30
}

umask 077; mkdir -p "$(dirname "$OUT")"
main 2>&1 | perl "$MASK" | tee "$OUT"
echo; echo "完整輸出：$OUT"
