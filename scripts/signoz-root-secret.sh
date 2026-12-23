#!/usr/bin/env bash
# 新 cluster（sre-internal-eks）SigNoz root 帳號的 Secret（sre-signoz/signoz-root-user）：建立或更新 email／密碼。
#   SigNoz 0.156 第一個註冊的 Admin 就是 root：不能用 UI 改密碼、不能用重設連結、不能 SSO 登入，
#   密碼只能靠設定 user.root.*（values 的 signoz_user_root_enabled／org_id＋這個 Secret）在 signoz 啟動時對齊。
#   用途：忘記密碼、換密碼。改完 Secret 要讓 signoz 重新啟動才生效（values 有變就跑 signoz-deploy.sh；沒變就 rollout restart，見最後的提示）。
#
# 這支腳本會：
#   1. 問 email（要跟新站現有 root 的 email 一樣；不一樣的話 SigNoz 會把現有 root 改成這個 email）
#      → 在 signoz-0 裡查這個 email 是否存在、org 是否就是 values 指定的那個（唯讀）
#   2. 問兩次密碼（不回顯）→ 用 SigNoz 的規則先檢查：密碼不合規則 signoz 會直接起不來
#   3. 輸入 yes 才寫入：經 stdin 用 kubectl create／replace（不用 apply：apply 會把明文存進 last-applied annotation）；
#      密碼不出現在指令列、不印、不落地、不進 git。寫完讀回比對雜湊。
# 用法：KCTX=<context> bash scripts/signoz-root-secret.sh
#   SKIP_LIVE_CHECK=yes：略過 signoz-0 裡的 email／org 檢查——只在 signoz-0 起不來（例如 Secret 內容錯）、要修 Secret 時用，寫完 delete pod signoz-0
#   ALLOW_EMAIL_CHANGE=yes：email 在新站不存在也寫（＝把現有 root 的 email 改成它）
# 需要：kubectl、ruby。
set -euo pipefail
cd "$(dirname "$0")/.."
NS=sre-signoz S=signoz-root-user VALUES=${VALUES:-sre-internal-eks/signoz-values.yaml}
die() { echo "!! $*" >&2; exit 1; }
[[ -n ${KCTX:-} ]] || die "要設 KCTX（例如 KCTX=arn:aws:eks:ap-southeast-1:327006267595:cluster/sre-internal-eks）"
K=(kubectl --context "$KCTX")
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT

ORG=$(ruby -ryaml -e 'e = (YAML.load_file(ARGV[0]).dig("signoz", "env") || {}); puts e["signoz_user_root_org_id"] if e["signoz_user_root_enabled"] == true || e["signoz_user_root_enabled"] == "true"' "$VALUES") \
  || die "讀 ${VALUES} 失敗"
[[ $ORG =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] \
  || die "${VALUES} 沒有開 signoz_user_root_enabled 或沒有合法的 signoz_user_root_org_id（現在：「${ORG}」）"

if "${K[@]}" -n "$NS" get secret "$S" > /dev/null 2> "$T/err"; then exists=1
else grep -q NotFound "$T/err" || die "讀 Secret 失敗（不是不存在）：$(head -c 300 "$T/err")"; exists=0; fi
echo "Secret ${NS}/${S}：$( ((exists)) && echo "已存在，會覆蓋" || echo "不存在，會建立")；root 的 org：${ORG}"

IFS= read -r -p "root 的 email（要跟新站「第一個註冊的 Admin」的 email 完全一樣）：" EMAIL
[[ $EMAIL =~ ^[^[:space:]@]+@[^[:space:]@]+\.[^[:space:]@]+$ ]] || die "email 格式不對：「${EMAIL}」"
# ctx <email> <輸出檔>：在 signoz-0 裡問 SigNoz（GET /api/v2/sessions/context：唯讀、免登入）
ctx() {
  local q; q=$(ruby -ruri -e 'puts URI.encode_www_form(email: ARGV[0], ref: "http://localhost:8080")' "$1")
  "${K[@]}" -n "$NS" exec signoz-0 -c signoz -- wget -qO- -T 10 "http://localhost:8080/api/v2/sessions/context?${q}" > "$2" 2> "$T/err" \
    || die "在 signoz-0 查詢失敗（signoz-0 沒在跑，或 SigNoz 不接受這個 email 格式）：$(head -c 300 "$T/err")
  signoz-0 起不來（例如 Secret 內容錯）而要修 Secret 時：SKIP_LIVE_CHECK=yes 重跑（略過線上檢查），寫完後 kubectl --context \"\$KCTX\" -n ${NS} delete pod signoz-0"
}
if [[ ${SKIP_LIVE_CHECK:-} == yes ]]; then
  echo "  ⚠️  SKIP_LIVE_CHECK=yes：不檢查 email 是否存在、org 是否正確（只用在 signoz-0 起不來、要修 Secret 的時候）"
else
  # 1) 用假 email 取「全部」org（帶真 email 時只回這個人所屬的 org）；2) 再查這個 email 有沒有帳號
  ctx org-check@example.com "$T/all.json"; ctx "$EMAIL" "$T/me.json"
  ruby -rjson -e 'all, me = ARGV[0, 2].map { |f| JSON.parse(File.read(f)) }
    [all, me].each { |j| abort "回應不是 success：#{j.inspect[0, 200]}" unless j["status"] == "success" }
    ids = all.dig("data", "orgs").to_a.map { |o| o["id"] }
    abort "線上的 org 是 #{ids.join(",")}，跟 values 的 #{ARGV[2]} 不符（root 設定會另建新 org）" unless ids == [ARGV[2]]
    abort "新站沒有這個 email 的帳號：寫進去的話 SigNoz 會把現有 root 帳號的 email 改成它（不是另建帳號）。確定要改 root 的 email 才加 ALLOW_EMAIL_CHANGE=yes 重跑" unless me.dig("data", "exists") || ENV["ALLOW_EMAIL_CHANGE"] == "yes"
    puts me.dig("data", "exists") ? "  ✅ 新站有這個 email 的帳號、org 也對（免登入查不出誰是 root：這個 email 必須是第一個註冊的 Admin，不是的話 root 對齊會失敗，重啟後看 log 確認）" : "  ⚠️  ALLOW_EMAIL_CHANGE=yes：現有 root 的 email 會改成這個"' "$T/all.json" "$T/me.json" "$ORG" \
    || die "檢查沒過（見上）"
fi

IFS= read -r -s -p "新密碼（不回顯）：" PW; echo
IFS= read -r -s -p "再輸入一次：" PW2; echo
[[ $PW == "$PW2" ]] || { unset PW PW2; die "兩次密碼不一樣"; }
unset PW2
# SigNoz 0.156 的規則（pkg/types/factor_password.go IsPasswordValid）：≥12 字、大小寫、數字、符號各至少一個，且只能用字母／數字／這些符號
# 密碼只用環境變數傳給 ruby（不 export：不進 kubectl 與它的憑證外掛的環境）；錯誤訊息不回顯密碼字元
PW=$PW ruby -e 'sym = %q[~!@#$%^&*()_+`-={}|[]\:"<>?,./].chars; p = ENV["PW"].to_s.dup.force_encoding("UTF-8")
  abort "密碼不是合法的 UTF-8" unless p.valid_encoding?
  c = p.chars; err = []
  err << "至少 12 字（現在 #{c.size}）" if c.size < 12
  err << "要有大寫字母" unless c.any? { |x| x =~ /\p{Lu}/ }
  err << "要有小寫字母" unless c.any? { |x| x =~ /\p{Ll}/ }
  err << "要有數字" unless c.any? { |x| x =~ /\p{N}/ }
  err << "要有符號（#{sym.join}）" unless c.any? { |x| sym.include?(x) }
  n = c.count { |x| !(x =~ /\p{L}|\p{N}/ || sym.include?(x)) }
  err << "有 #{n} 個不允許的字元（只能用字母、數字和上列符號；空白、單引號、分號等都不行）" if n > 0
  abort "密碼不合 SigNoz 規則（不合的話 signoz 會起不來）：" + err.join("；") unless err.empty?' \
  || { unset PW; die "請換一個密碼重跑"; }

IFS= read -r -p "寫入 Secret ${NS}/${S}？輸入 yes 繼續：" ans
[[ $ans == yes ]] || { unset PW; die "沒有寫入"; }
mode=$( ((exists)) && echo replace || echo create)
EMAIL=$EMAIL PW=$PW ruby -rjson -e 'puts JSON.generate({ apiVersion: "v1", kind: "Secret", type: "Opaque",
    metadata: { name: ARGV[0], namespace: ARGV[1], labels: { "app.kubernetes.io/part-of" => "signoz" } },
    stringData: { "SIGNOZ_USER_ROOT_EMAIL" => ENV["EMAIL"], "SIGNOZ_USER_ROOT_PASSWORD" => ENV["PW"] } })' "$S" "$NS" \
  | "${K[@]}" "$mode" -f - > /dev/null || { unset PW; die "kubectl ${mode} Secret 失敗"; }
# 讀回比對（只比雜湊，不印內容）
want=$(printf %s "$PW" | shasum -a 256 | cut -d' ' -f1); unset PW
got=$("${K[@]}" -n "$NS" get secret "$S" -o jsonpath='{.data.SIGNOZ_USER_ROOT_PASSWORD}' | base64 -d | shasum -a 256 | cut -d' ' -f1) \
  || die "已寫入，但讀回 Secret 失敗：請手動確認 kubectl --context \"\$KCTX\" -n ${NS} get secret ${S}"
gotmail=$("${K[@]}" -n "$NS" get secret "$S" -o jsonpath='{.data.SIGNOZ_USER_ROOT_EMAIL}' | base64 -d) \
  || die "已寫入，但讀回 Secret 失敗：請手動確認 kubectl --context \"\$KCTX\" -n ${NS} get secret ${S}"
[[ $got == "$want" && $gotmail == "$EMAIL" ]] || die "寫入後讀回不一致"
ann=$("${K[@]}" -n "$NS" get secret "$S" -o jsonpath='{.metadata.annotations.kubectl\.kubernetes\.io/last-applied-configuration}') || ann=""
[[ -z $ann ]] || echo "  ⚠️  Secret 上有 last-applied annotation（以前被 kubectl apply 過，可能含明文）：kubectl --context \"\$KCTX\" -n ${NS} annotate secret ${S} kubectl.kubernetes.io/last-applied-configuration-"
echo "  ✅ Secret ${NS}/${S} 已$( [[ $mode == create ]] && echo 建立 || echo 更新)（email ${EMAIL}、密碼已比對雜湊）"
echo
echo "接著讓 signoz 重新啟動才會生效（Secret 改了不會自動重啟；helm 部署若 values 沒變也不會重啟）："
echo "  values 有改（第一次開 root）：KCTX=\"\$KCTX\" bash scripts/signoz-deploy.sh 看差異，再加 CONFIRM=yes（部署後會檢查 root 對齊結果）"
echo "  values 沒改（只換密碼）：依序跑"
echo "    kubectl --context \"\$KCTX\" -n ${NS} rollout restart statefulset/signoz"
echo "    kubectl --context \"\$KCTX\" -n ${NS} rollout status statefulset/signoz"
echo "    kubectl --context \"\$KCTX\" -n ${NS} logs signoz-0 -c signoz | grep 'root user reconciliation'"
echo "    （要看到 completed successfully；看到 failed 就是 email 不是 root 或設定有誤）"
