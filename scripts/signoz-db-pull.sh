#!/usr/bin/env bash
# 把 SigNoz 的 sqlite（使用者、API key、SSO、告警規則、通知管道、dashboard、trace funnel…）複製到本機，給 scripts/signoz-db-inspect.sh 檢查。
#   SigNoz 必須完全停著（replicas=0、沒有任何 pod 在用這個 PVC）。開一個暫時的 busybox pod 以唯讀方式掛 PVC，
#   tar 出 signoz.db（含 -wal/-shm），本機比對 sha256 與 sqlite integrity_check，最後刪掉暫時 pod 並確認真的刪掉。
#   不改 sqlite 檔；但 EBS 掛載時檔案系統層（ext4 journal／superblock）仍可能寫入，要「完全不碰」得先打 EBS snapshot 再從 snapshot 掛。
#   暫時 pod 沿用 SigNoz statefulset 的 nodeSelector／tolerations／affinity（EBS 只能掛在同一個 AZ），以 root 執行才讀得到 0600 的 db。
# 用法：bash scripts/signoz-db-pull.sh        OUT=~/incident-2026-11-07-evidence/signoz-db-<時間>
set -u
export KUBECTL_REMOTE_COMMAND_WEBSOCKETS=false
NS=signoz
STS=${STS:-signoz}
IMG=${IMG:-public.ecr.aws/docker/library/busybox:1.36.1}
POD=signoz-db-reader-$(date +%s)
OUT=${OUT:-$HOME/incident-2026-11-07-evidence/signoz-db-$(date -u +%Y%m%dT%H%M%SZ)}
T=$(mktemp -d)
CREATED=0
cleanup() {
  rm -rf "$T"
  [[ $CREATED == 1 ]] || return
  if kubectl -n $NS delete pod "$POD" --ignore-not-found --wait=true --timeout=180s >/dev/null 2>"$T.err" \
     && ! kubectl -n $NS get pod "$POD" >/dev/null 2>&1; then
    echo "暫時 pod ${POD} 已刪除"
  else
    echo "!! 暫時 pod ${POD} 沒刪成功（$(head -c 200 "$T.err" 2>/dev/null)），請手動：kubectl -n $NS delete pod ${POD}"
  fi
  rm -f "$T.err"
}
trap cleanup EXIT

kubectl -n $NS get sts "$STS" -o json > "$T/sts.json" || exit 1
read -r replicas cur claim <<<"$(python3 -I - "$T/sts.json" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))
vct = [v["metadata"]["name"] for v in s["spec"].get("volumeClaimTemplates", [])]
print(s["spec"].get("replicas", 1), s["status"].get("replicas", 0), (vct[0] + "-" + s["metadata"]["name"] + "-0") if vct else "-")
PY
)"
echo "statefulset ${STS}: spec.replicas=${replicas} status.replicas=${cur} pvc=${claim}"
[[ $replicas == 0 && $cur == 0 ]] || { echo "SigNoz 還在跑或還在關（replicas=${replicas}/${cur}），先停掉再複製，避免讀到寫一半的資料庫"; exit 1; }
kubectl -n $NS get pvc "$claim" >/dev/null || { echo "找不到 PVC ${claim}"; exit 1; }
users=$(kubectl -n $NS get pods -o jsonpath='{range .items[*]}{.metadata.name}{" "}{range .spec.volumes[*]}{.persistentVolumeClaim.claimName}{" "}{end}{"\n"}{end}' | awk -v c="$claim" '{for (i = 2; i <= NF; i++) if ($i == c) print $1}')
[[ -z $users ]] || { echo "還有 pod 掛著 ${claim}：${users}（含 Terminating），等它們結束再跑"; exit 1; }

python3 -I - "$T/sts.json" "$POD" "$IMG" "$claim" > "$T/pod.json" <<'PY'
import json, sys
s, pod, img, claim = json.load(open(sys.argv[1])), sys.argv[2], sys.argv[3], sys.argv[4]
tpl = s["spec"]["template"]["spec"]
spec = {
    "restartPolicy": "Never", "activeDeadlineSeconds": 900, "automountServiceAccountToken": False, "terminationGracePeriodSeconds": 1,
    "securityContext": {"runAsUser": 0},
    # sleep 當 PID 1 收不到 SIGTERM，刪 pod 會卡滿 grace period；用 sh 接 TERM 立刻結束
    "containers": [{"name": "reader", "image": img, "command": ["sh", "-c", "trap 'exit 0' TERM; sleep 900 & wait"],
                    "volumeMounts": [{"name": "db", "mountPath": "/data", "readOnly": True}],
                    "resources": {"requests": {"cpu": "10m", "memory": "16Mi"}, "limits": {"memory": "64Mi"}}}],
    "volumes": [{"name": "db", "persistentVolumeClaim": {"claimName": claim, "readOnly": True}}],
}
for k in ("nodeSelector", "tolerations", "affinity"):
    if tpl.get(k): spec[k] = tpl[k]
print(json.dumps({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": pod, "namespace": "signoz", "labels": {"app": "signoz-db-reader"}}, "spec": spec}))
PY
kubectl -n $NS apply -f "$T/pod.json" || exit 1
CREATED=1
kubectl -n $NS wait pod "$POD" --for=condition=Ready --timeout=180s || { kubectl -n $NS describe pod "$POD" | tail -15; exit 1; }

echo "--- PVC 內容"
kubectl -n $NS exec "$POD" -- ls -la --full-time /data
files=$(kubectl -n $NS exec "$POD" -- sh -c 'cd /data && ls signoz.db signoz.db-wal signoz.db-shm 2>/dev/null' | tr '\n' ' ')
[[ " $files " == *" signoz.db "* ]] || { echo "PVC 裡找不到 signoz.db（實際檔案見上面清單），中止"; exit 1; }
umask 077; mkdir -p "$OUT"
kubectl -n $NS exec "$POD" -- sh -c "cd /data && sha256sum $files" > "$OUT/sha256-pod.txt"
kubectl -n $NS exec "$POD" -- sh -c "cd /data && tar cf - $files" | tar xf - -C "$OUT" || { echo "複製失敗"; exit 1; }
(cd "$OUT" && shasum -a 256 $files) > "$OUT/sha256-local.txt"
n_pod=$(wc -l < "$OUT/sha256-pod.txt" | tr -d ' '); n_want=$(wc -w <<<"$files" | tr -d ' ')
if [[ $n_pod == "$n_want" ]] && diff <(awk '{print $1, $2}' "$OUT/sha256-pod.txt") <(awk '{print $1, $2}' "$OUT/sha256-local.txt") >/dev/null; then
  echo "sha256 與 pod 內一致（${n_want} 個檔）："; cat "$OUT/sha256-local.txt"
else
  echo "!! sha256 不一致或檔案數不符（傳輸被截斷？）"; diff "$OUT/sha256-pod.txt" "$OUT/sha256-local.txt"; exit 1
fi
chmod 400 "$OUT"/signoz.db*
# 有 -wal 時要讓 sqlite 套用 WAL，所以在暫存複本上檢查，不動證據檔
mkdir -p "$T/w" && cp "$OUT"/signoz.db* "$T/w/" && chmod 600 "$T/w"/*
echo "integrity_check: $(sqlite3 "$T/w/signoz.db" 'PRAGMA integrity_check;' 2>&1 | head -3)"
echo "表數量: $(sqlite3 "$T/w/signoz.db" "SELECT count(*) FROM sqlite_master WHERE type='table';" 2>&1)"
echo "完成：${OUT}"
