#!/usr/bin/env bash
# 換掉 clickhouse_operator 帳號的密碼（operator 用它連 ClickHouse 做 metrics 與 schema 維護；有全部權限）。
#   operator 從 Secret（預設 clickhouse-operator，見 operator 設定 clickhouse.access.secret.name）讀帳密，只在啟動時讀一次；
#   重啟後再改 CHI 的 spec.taskID 觸發 reconcile，operator 才會重新產生 ClickHouse 的 users 設定（chop-generated-users.xml，寫新密碼的 sha256）。
#   users 設定不在 operator 的重啟規則內 → ClickHouse 熱載入，不重啟。
# 預設只做預檢（唯讀）；CONFIRM=yes 才會：產生 32 字元隨機密碼 → 經 stdin 寫進 Secret（不印出、不落地）→ 重啟 operator
#   → 等 users 設定換成新雜湊、確認 ClickHouse 沒被重啟、operator 沒有登入錯誤。
# 密碼不用另外保存：只有 operator 在用；需要時再跑一次本腳本換新的即可。
# ⚠️ 這個 Secret 由 operator 的 helm chart 建立（預設密碼 clickhouse_operator_password），升級 operator chart 會把它改回預設值。
#   每次升級 operator chart 後，先跑預檢；顯示「是 helm 預設值」就再跑一次 CONFIRM=yes。
#   （不要用 --set secret.create=false：helm 會把現有 Secret 刪掉，operator 就讀不到帳密。）
# 用法：bash scripts/ch-operator-password-rotate.sh            預檢
#       CONFIRM=yes bash scripts/ch-operator-password-rotate.sh 執行
set -u
NS=signoz
OP_DEPLOY=${OP_DEPLOY:-clickhouse-operator-altinity-clickhouse-operator}
OP_CM=${OP_CM:-clickhouse-operator-altinity-clickhouse-operator-files}
CHI=${CHI:-signoz}
PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
DEFAULT_SHA=$(printf %s clickhouse_operator_password | shasum -a 256 | cut -d' ' -f1)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT

# 從 operator 設定讀出 Secret 名稱與 namespace（空 namespace = operator 所在 namespace）
kubectl -n $NS get cm "$OP_CM" -o jsonpath='{.data.config\.yaml}' > "$T/config.yaml" || { echo "讀不到 operator 設定 ${OP_CM}"; exit 1; }
read -r SECRET SECRET_NS <<<"$(ruby -ryaml -e 'a = (YAML.load_file(ARGV[0]).dig("clickhouse", "access", "secret") || {}); puts [a["name"].to_s, a["namespace"].to_s].map { |x| x.empty? ? "-" : x }.join(" ")' "$T/config.yaml")"
[[ $SECRET_NS == - ]] && SECRET_NS=$NS
[[ $SECRET != - ]] || { echo "operator 設定沒有指定 access.secret.name（帳密寫死在設定檔），這支腳本不適用，中止"; exit 1; }
echo "operator 帳密來源：Secret ${SECRET_NS}/${SECRET}"

user=$(kubectl -n "$SECRET_NS" get secret "$SECRET" -o jsonpath='{.data.username}' | base64 -d) || exit 1
cur_sha=$(kubectl -n "$SECRET_NS" get secret "$SECRET" -o jsonpath='{.data.password}' | base64 -d | shasum -a 256 | cut -d' ' -f1)
echo "帳號：${user}　目前密碼：$([[ $cur_sha == "$DEFAULT_SHA" ]] && echo '是 helm 預設值' || echo '不是預設值')"
echo "Secret 管理者：$(kubectl -n "$SECRET_NS" get secret "$SECRET" -o jsonpath='{.metadata.labels.app\.kubernetes\.io/managed-by} {.metadata.annotations.meta\.helm\.sh/release-name}')"
kubectl -n $NS get deploy "$OP_DEPLOY" -o jsonpath='operator：{.metadata.name}  ready={.status.readyReplicas}/{.spec.replicas}  image={.spec.template.spec.containers[0].image}{"\n"}' || exit 1
for P in "${PODS[@]}"; do
  echo "${P}：uptime $(kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client -q 'SELECT uptime()') 秒"
done

[[ ${CONFIRM:-} == yes ]] || { echo; echo "（預檢完成，沒有改任何東西。確認無誤後：CONFIRM=yes bash scripts/ch-operator-password-rotate.sh）"; exit 0; }

# 記下執行前各 pod 的 uptime（macOS 內建 bash 3.2 沒有關聯陣列，用平行陣列）
UP0=()
for P in "${PODS[@]}"; do UP0+=("$(kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client -q 'SELECT uptime()')"); done

echo; echo "=== 1. 產生新密碼並寫進 Secret（經 stdin，不出現在指令列或畫面）"
pw=$(LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 32)
[[ ${#pw} == 32 ]] || { echo "產生密碼失敗"; exit 1; }
new_sha=$(printf %s "$pw" | shasum -a 256 | cut -d' ' -f1)
printf '{"stringData":{"password":"%s"}}' "$pw" | kubectl -n "$SECRET_NS" patch secret "$SECRET" --type=merge --patch-file /dev/stdin || exit 1
unset pw
chk=$(kubectl -n "$SECRET_NS" get secret "$SECRET" -o jsonpath='{.data.password}' | base64 -d | shasum -a 256 | cut -d' ' -f1)
[[ $chk == "$new_sha" ]] && echo "Secret 已更新" || { echo "!! Secret 內容不是剛產生的密碼，中止"; exit 1; }

echo; echo "=== 2. 重啟 operator 讓它讀新密碼，再改 CHI 的 taskID 觸發 reconcile（不動 ClickHouse）"
kubectl -n $NS rollout restart deploy "$OP_DEPLOY" && kubectl -n $NS rollout status deploy "$OP_DEPLOY" --timeout=180s || exit 1
# operator 不會因為自己的設定變了就重跑既有 CHI（官方文件：要改 spec.taskID 才會 reconcile）。
# 改 taskID 只觸發 reconcile；這次的實際差異只有 users 設定 → 熱載入，不重啟 ClickHouse。
kubectl -n $NS patch chi "$CHI" --type=merge -p "{\"spec\":{\"taskID\":\"rotate-operator-password-$(date -u +%Y%m%dT%H%M%SZ)\"}}" || exit 1

echo; echo "=== 3. 等 ClickHouse 的 users 設定換成新密碼（operator 重新產生 → configmap 同步 → 熱載入，最多等 6 分鐘）"
ok=0
for i in $(seq 1 36); do
  done_n=0
  for P in "${PODS[@]}"; do
    has_new=$(kubectl -n $NS exec "$P" -c clickhouse -- sh -c "grep -c '$new_sha' /var/lib/clickhouse/preprocessed_configs/users.xml 2>/dev/null" 2>/dev/null | tr -d ' ')
    [[ ${has_new:-0} -ge 1 ]] && done_n=$((done_n + 1))
  done
  [[ $done_n == ${#PODS[@]} ]] && { ok=1; break; }
  sleep 10
done
[[ $ok == 1 ]] && echo "兩顆的 users 設定都已是新密碼" || echo "!! 6 分鐘內沒有全部換到新密碼，看下面 operator log"

echo; echo "=== 4. 驗證"
for i in "${!PODS[@]}"; do
  P=${PODS[$i]}
  up=$(kubectl -n $NS exec "$P" -c clickhouse -- clickhouse-client -q 'SELECT uptime()')
  old=$(kubectl -n $NS exec "$P" -c clickhouse -- sh -c "grep -R -l -e '$DEFAULT_SHA' -e '>clickhouse_operator_password<' /etc/clickhouse-server/users.d /var/lib/clickhouse/preprocessed_configs/users.xml 2>/dev/null | wc -l" | tr -d ' ')
  [[ $up =~ ^[0-9]+$ && $up -ge ${UP0[$i]} ]] && r="沒被重啟" || r="!! 被重啟了（或查不到 uptime）"
  echo "${P}：uptime ${up} 秒（${r}）；預設密碼殘留檔案數 ${old}（應為 0）"
done
echo "--- operator 重啟後的 log 裡和登入／連線失敗有關的行（正常：空，或只有重啟當下幾筆）"
kubectl -n $NS logs deploy/"$OP_DEPLOY" --since=10m 2>&1 | grep -i -E 'authentication|password|auth fail|code: 516|401' | sed -E 's/[A-Za-z0-9+\/=_-]{24,}/<long>/g' | tail -10
echo
echo "完成。⚠️ 之後升級 operator helm chart，密碼會被改回預設值；升級後先跑預檢，必要時再換一次。"
