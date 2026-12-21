#!/usr/bin/env bash
# 建立／換密碼：ClickHouse 專屬帳號 signoz、bi_export、signoz_query（定義在 CRD/clickhouse.yaml 的 spec.configuration.users）。
#   密碼：32 字元隨機，明文經 stdin 寫進 k8s Secret clickhouse-<帳號>（username／password；不印、不落地、不進 git，
#         用 create／patch 寫入，不用 apply——apply 會把明文存進 last-applied annotation），
#         SHA-256 寫回 CRD 的 <帳號>/password_sha256_hex（雜湊進 git 是安全的：32 字元隨機密碼無法反推）。
#   套用：只把這些帳號開頭的 key 以 merge patch 打到 CHI（default 與其他段落不動，不受線上手改影響）；
#         users 設定不在 operator 重啟規則內 → ClickHouse 熱載入、不重啟。
#   驗證：每個帳號用 Secret 裡的密碼「實際登入兩顆」直到成功（換密碼時也要等新雜湊熱載入），再各跑一個該能做、一個該被拒的查詢；
#         首次建立若 6 分鐘內登入不了 → 自動把這次加的帳號從 CHI 移除（壞掉的 users 設定不能留著，重啟可能起不來）。
# 用法：bash scripts/ch-app-users.sh                       預檢（唯讀）
#       CONFIRM=yes bash scripts/ch-app-users.sh           建立缺的 Secret、填雜湊、套用、驗證（已存在的 Secret 沿用原密碼）
#       ROTATE="bi_export" CONFIRM=yes bash …              換指定帳號密碼（空白或逗號分隔；之後重啟用到它的服務才生效）
#       ONLY="signoz_query" CONFIRM=yes bash …             只處理指定帳號（其他帳號的 key 不動）
#       ONLY="signoz_query" ROLLBACK=yes bash …            從 CHI 移除指定帳號（一定要帶 ONLY；可重複執行；Secret 與 CRD 不動）
# 新 cluster（sre-internal-eks）：ClickHouse 在 sre-clickhouse、用帳號的服務在 sre-signoz（Secret 要跟使用它的 pod 同一個 namespace），
#   CRD 是 sre-internal-eks/clickhouse.yaml。環境變數：
#     KCTX=<context>  NS=sre-clickhouse  SECRET_NS=sre-signoz  CRD=sre-internal-eks/clickhouse.yaml
#     BI_HOST=signozformat-data.s3.ap-southeast-1.amazonaws.com（驗證 remote()／url() 被拒用的名單內主機）
#   第一次（CHI 還沒建）：BOOTSTRAP=yes CONFIRM=yes … → 只建 Secret、把雜湊寫進 CRD，不碰 ClickHouse；之後再 kubectl apply CRD。
#   CHI 建好、SigNoz migrator 建完表後：不帶 BOOTSTRAP 再跑一次 CONFIRM=yes … → 沿用 Secret、登入兩顆並跑權限檢查。
# 執行後記得 commit CRD 檔（雜湊有變）。
set -u
NS=${NS:-signoz}
# 非舊 cluster 時，Secret 放哪個 namespace 一定要明講（新 cluster 是 sre-signoz，用帳號的服務在那裡；預設跟 NS 相同會放錯地方）
[[ $NS == signoz || -n ${SECRET_NS:-} ]] || { echo "NS=${NS} 不是舊 cluster，要明確指定 SECRET_NS（新 cluster：SECRET_NS=sre-signoz），中止"; exit 1; }
SECRET_NS=${SECRET_NS:-$NS}
# 只允許兩種組合：舊 cluster（Secret 跟 CHI 同在 signoz）、新 cluster（CHI 在 sre-clickhouse、Secret 在 sre-signoz）
case "$NS:$SECRET_NS" in
  signoz:signoz|sre-clickhouse:sre-signoz) ;;
  *) echo "NS=${NS} SECRET_NS=${SECRET_NS} 不是允許的組合（舊：signoz/signoz；新：sre-clickhouse/sre-signoz），中止"; exit 1;;
esac
# 模式互斥：ROLLBACK 會直接改線上 CHI，不能跟 BOOTSTRAP 混用（環境變數殘留時也擋）
[[ ${BOOTSTRAP:-} == yes && ${ROLLBACK:-} == yes ]] && { echo "BOOTSTRAP 與 ROLLBACK 不能同時使用，中止"; exit 1; }
CHI=signoz
REPO=$(cd "$(dirname "$0")/.." && pwd)
CRD=${CRD:-$REPO/CRD/clickhouse.yaml}
[[ $CRD == /* ]] || CRD=$REPO/$CRD
[[ -f $CRD ]] || { echo "找不到 CRD 檔 ${CRD}"; exit 1; }
# CRD 檔與目標 namespace 必須一致：避免對新 cluster 跑、卻把新密碼的雜湊寫進舊 cluster 的 CRD（或反過來把舊設定推到新 CHI）
crd_ns=$(ruby -ryaml -e 'puts YAML.load_file(ARGV[0]).dig("metadata","namespace").to_s' "$CRD") || { echo "讀不到 ${CRD} 的 metadata.namespace"; exit 1; }
[[ $crd_ns == "$NS" ]] || { echo "CRD ${CRD#$REPO/} 的 namespace 是「${crd_ns}」，但 NS=${NS}：CRD 與目標不一致，中止（新 cluster 要帶 CRD=sre-internal-eks/clickhouse.yaml）"; exit 1; }
# 驗證 remote()／url() 被拒時要用「名單內」的主機（名單外會先回 491、測不到權限）：預設取 CRD 名單裡的 S3 主機
BI_HOST_SET=${BI_HOST:-}
BI_HOST=${BI_HOST:-$(ruby -ryaml -e 'x = YAML.load_file(ARGV[0]).dig("spec","configuration","files").to_h.values.join; puts x[%r{<host>([^<]*\.s3\.[^<]*)</host>}, 1].to_s' "$CRD")}
[[ -n $BI_HOST ]] || { echo "CRD 的 remote_url_allow_hosts 裡找不到 S3 主機，請用 BI_HOST= 指定"; exit 1; }
# 提示訊息裡的「重跑指令」要帶上這次的目標參數（shell 跳脫過），照抄才不會打到別的 cluster；ONLY 另外帶
q() { printf '%q' "$1"; }
ENVP="${KCTX:+KCTX=$(q "$KCTX") }NS=$(q "$NS") SECRET_NS=$(q "$SECRET_NS") CRD=$(q "${CRD#$REPO/}") ${BI_HOST_SET:+BI_HOST=$(q "$BI_HOST_SET") }"
ONLYP="${ONLY:+ONLY=$(q "$ONLY") }"
# 印給人照抄的 kubectl 指令也要帶 context
KC="kubectl${KCTX:+ --context $(q "$KCTX")}"
# KCTX 有值就每個 kubectl 都帶 --context（不切換使用者的目前 context）
kubectl() { command kubectl ${KCTX:+--context "$KCTX"} "$@"; }
# 確認目標 cluster 真的有這兩個 namespace：KCTX 指新 cluster、NS 卻是舊的 signoz（或反過來）會在這裡被擋
kubectl get ns "$NS" "$SECRET_NS" >/dev/null || { echo "目標 cluster（${KCTX:-目前 context}）沒有 namespace ${NS} 或 ${SECRET_NS}：cluster 與 NS 不一致，中止"; exit 1; }
# 新 cluster 不能沿用舊 cluster 的任何密碼：收集舊 CRD 裡所有 password_sha256_hex，讀不到就中止
OLD_CRD=$REPO/CRD/clickhouse.yaml
OLD_HASHES=""
if [[ $CRD != "$OLD_CRD" ]]; then
  OLD_HASHES=$(ruby -ryaml -e 'u = YAML.load_file(ARGV[0]).dig("spec","configuration","users").to_h; puts u.select { |k, v| k.end_with?("/password_sha256_hex") && v.to_s =~ /\A\h{64}\z/ }.values' "$OLD_CRD") \
    && [[ -n $OLD_HASHES ]] || { echo "讀不到舊 CRD（${OLD_CRD#$REPO/}）的密碼雜湊，無法確認沒有沿用舊密碼，中止"; exit 1; }
fi
is_old_hash() { [[ -n $OLD_HASHES ]] && grep -q -x -F "$1" <<< "$OLD_HASHES"; }
ALL_USERS=(signoz bi_export signoz_query)
USERS=("${ALL_USERS[@]}")
if [[ -n ${ONLY:-} ]]; then
  USERS=(); IFS=$' \t\n,' read -r -a _only <<< "$ONLY"
  for u in ${_only[@]+"${_only[@]}"}; do
    [[ " ${ALL_USERS[*]} " == *" $u "* ]] || { echo "ONLY 裡的「${u}」不是這支腳本管理的帳號（${ALL_USERS[*]}），中止"; exit 1; }
    USERS+=("$u")
  done
  [[ ${#USERS[@]} -gt 0 ]] || { echo "ONLY 是空的，中止"; exit 1; }
fi
has_user() { [[ " ${USERS[*]} " == *" $1 "* ]]; }
PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
HOSTS=(chi-signoz-cluster-0-0 chi-signoz-cluster-0-1)
PLACEHOLDER=__SET_BY_scripts/ch-app-users.sh__
EMPTY_SHA=$(printf '' | shasum -a 256 | cut -d' ' -f1)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
secret_of() { echo "clickhouse-${1//_/-}"; }
crd_hash() { ruby -ryaml -e 'puts YAML.load_file(ARGV[0]).dig("spec","configuration","users","#{ARGV[1]}/password_sha256_hex").to_s' "$CRD" "$1"; }
ch() { kubectl -n $NS exec "$1" -c clickhouse -- clickhouse-client -q "$2" 2>&1; }
# Secret 狀態：有／無／錯誤（只有明確 NotFound 才算「無」，其他錯誤不能當成不存在而重產密碼）
secret_state() {
  local err
  if kubectl -n $SECRET_NS get secret "$(secret_of "$1")" >/dev/null 2>"$T/err"; then echo 有
  elif grep -q -i 'NotFound' "$T/err"; then echo 無
  else echo "錯誤：$(head -c 120 "$T/err")"; fi
}
# 讀 Secret 密碼算雜湊；讀不到、或是空字串的雜湊都回空（避免把「無密碼」寫進 CRD）
secret_hash() {
  local b64 h
  b64=$(kubectl -n $SECRET_NS get secret "$(secret_of "$1")" -o jsonpath='{.data.password}' 2>/dev/null) || return 1
  [[ -n $b64 ]] || return 1
  # 既有密碼要能經 stdin→環境變數完整傳遞：單行、16 字元以上、前後沒有空白（本腳本產生的是 32 字元英數字）
  local n_lines
  n_lines=$(printf %s "$b64" | base64 -d | wc -l | tr -d ' ')
  [[ $n_lines == 0 ]] || return 1
  printf %s "$b64" | base64 -d | LC_ALL=C grep -q -E '^[^[:space:]].{14,}[^[:space:]]$' || return 1
  h=$(printf %s "$b64" | base64 -d | shasum -a 256 | cut -d' ' -f1)
  [[ ${#h} == 64 && $h != "$EMPTY_SHA" ]] || return 1
  echo "$h"
}
# 線上 CHI 裡這些帳號的所有 key（含 CRD 沒有、被手動加的；只刪一部分會讓帳號以 operator 預設密碼 "default"、無授權限制留下來）
live_keys() { kubectl -n $NS get chi $CHI -o json | ruby -rjson -e 'us = ARGV[0].split; u = JSON.parse(STDIN.read).dig("spec","configuration","users").to_h
  puts JSON.generate(u.keys.select { |k| us.include?(k.split("/").first) })' "$1"; }
rollback() {  # rollback "<帳號 …>"：merge patch 把這些帳號的所有 key 設成 null；不存在的 key 不會失敗，可重複執行
  local who=$1 keys left
  keys=$(live_keys "$who") || { echo "!! 讀不到線上 CHI"; return 1; }
  echo "  移除：${keys}"
  ruby -rjson -e 'puts JSON.generate({ spec: { configuration: { users: JSON.parse(ARGV[0]).to_h { |k| [k, nil] } } } })' "$keys" > "$T/rb.json"
  kubectl -n $NS patch chi $CHI --type=merge --patch-file "$T/rb.json" || return 1
  left=$(live_keys "$who")
  [[ $left == "[]" ]] && echo "  已確認線上 CHI 沒有這些帳號的 key" || { echo "!! 線上 CHI 還留著：${left}"; return 1; }
}

if [[ ${ROLLBACK:-} == yes ]]; then
  # 一次移除全部會讓 collector（signoz）與 BI（bi_export）立刻斷線，所以一定要明確指定
  [[ -n ${ONLY:-} ]] || { echo "ROLLBACK 要搭配 ONLY 指定帳號（例如 ONLY=\"signoz_query\"），中止"; exit 1; }
  rollback "${USERS[*]}" && echo "已送出；約 2 分鐘熱載入。Secret 與 CRD 檔沒有動。"
  exit
fi

# ROTATE 解析成陣列（空白、tab、換行、逗號都可分隔），之後一律用陣列比對
ROT_LIST=(); ROT_TOKENS=()
IFS=$' \t\n,' read -r -a ROT_TOKENS <<< "${ROTATE:-}"   # read -a 只分詞、不做檔名展開（ROTATE='signo?' 不會變成 signoz）
for r in ${ROT_TOKENS[@]+"${ROT_TOKENS[@]}"}; do
  [[ " ${USERS[*]} " == *" $r "* ]] || { echo "ROTATE 裡的「${r}」不是這支腳本管理的帳號（${USERS[*]}），中止"; exit 1; }
  ROT_LIST+=("$r")
done
in_rot() { local r; for r in ${ROT_LIST[@]+"${ROT_LIST[@]}"}; do [[ $r == "$1" ]] && return 0; done; return 1; }

ROTATED=0; CHANGED=0
# 從這裡起任何失敗都走 on_fail：換過密碼的 Secret 已是新值、CHI 可能還是舊雜湊 → 用到它的服務重啟會登入失敗
on_fail() {
  echo "!! $1"
  if [[ $ROTATED == 1 ]]; then echo "!! Secret 已換成新密碼但 ClickHouse 可能還沒套用：修好原因後立刻重跑 ${ENVP}${ONLYP}CONFIRM=yes bash scripts/ch-app-users.sh（不要帶 ROTATE）"
  elif [[ $CHANGED == 0 ]]; then echo "   （沒有改任何東西）"; fi
  exit 1
}
# 第 1 步（BOOTSTRAP 模式也只做這步）：建立／沿用 Secret，把雜湊寫進 CRD 檔
step_secrets() {
  echo; echo "=== 1. Secret 與 CRD 雜湊"
  for u in "${USERS[@]}"; do
    s=$(secret_of "$u"); st=$(secret_state "$u")
    case $st in
      有) if in_rot "$u"; then mode=patch; else mode=keep; fi ;;
      無) mode=create ;;
      *) on_fail "讀 Secret ${s} 失敗（${st}）" ;;
    esac
    if [[ $mode != keep ]]; then
      pw=$(LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 32)
      [[ ${#pw} == 32 ]] || on_fail "產生密碼失敗"
      CHANGED=1; [[ $mode == patch ]] && ROTATED=1   # 先標記：送出後即使回應失敗，Secret 也可能已被寫入
      if [[ $mode == create ]]; then
        printf '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"%s","namespace":"%s","labels":{"app.kubernetes.io/part-of":"signoz-clickhouse-users"}},"type":"Opaque","stringData":{"username":"%s","password":"%s"}}' "$s" "$SECRET_NS" "$u" "$pw" \
          | kubectl create -f - >/dev/null || on_fail "建立 Secret ${s} 失敗"
      else
        printf '{"stringData":{"password":"%s"}}' "$pw" | kubectl -n $SECRET_NS patch secret "$s" --type=merge --patch-file /dev/stdin >/dev/null || on_fail "更新 Secret ${s} 失敗"
      fi
      want=$(printf %s "$pw" | shasum -a 256 | cut -d' ' -f1); unset pw
      echo "  ${u}：Secret ${s} 已寫入新密碼"
    else
      want=""; echo "  ${u}：Secret ${s} 已存在，沿用"
    fi
    # 舊版／他人用 kubectl apply 建的 Secret，last-applied annotation 可能含明文密碼 → 清掉並確認
    ann=$(kubectl -n $SECRET_NS get secret "$s" -o jsonpath='{.metadata.annotations}') || on_fail "讀不到 ${s} 的 annotation（不能當成沒有）"
    if [[ $ann == *last-applied-configuration* ]]; then
      kubectl -n $SECRET_NS annotate secret "$s" kubectl.kubernetes.io/last-applied-configuration- >/dev/null || on_fail "清除 ${s} 的 last-applied annotation 失敗"
      ann=$(kubectl -n $SECRET_NS get secret "$s" -o jsonpath='{.metadata.annotations}') || on_fail "清除後讀不到 ${s} 的 annotation，無法確認"
      [[ $ann == *last-applied-configuration* ]] && on_fail "${s} 的 last-applied annotation 清不掉"
      echo "  ${u}：已清除 ${s} 上可能含明文的 last-applied annotation"
    fi
    h=$(secret_hash "$u") || on_fail "讀不到 ${s} 的密碼，或格式不能用（要單行、16 字元以上、前後沒有空白）"
    is_old_hash "$h" && on_fail "${s} 的密碼跟舊 cluster 的某個帳號相同（從舊 cluster 搬來的？）：刪掉這個 Secret 讓腳本重產"
    [[ -z $want || $h == "$want" ]] || on_fail "${s} 讀回的不是剛寫入的密碼"
    ruby -e 'f, u, h = ARGV; s = File.read(f); re = /^(\s*#{Regexp.escape(u)}\/password_sha256_hex:\s*)"[^"]*"/
             abort("CRD 找不到 #{u}/password_sha256_hex") unless s =~ re
             File.write(f, s.sub(re) { "#{$1}\"#{h}\"" })' "$CRD" "$u" "$h" || on_fail "寫入 CRD 失敗"
  done
  grep -q -F "password_sha256_hex: \"$PLACEHOLDER\"" "$CRD" && on_fail "CRD 還有未填的雜湊，中止"
  echo "  CRD 已更新（記得 commit）"
}

if [[ ${BOOTSTRAP:-} == yes ]]; then
  # 新 cluster 第一次：CHI 還不存在，只能先準備 Secret 與雜湊（CHI 一建立就帶著正確的 users 設定）。
  # CHI 已存在時不走這裡：要用一般模式（會比對線上設定、登入驗證）。
  if kubectl -n $NS get chi $CHI >/dev/null 2>"$T/err"; then echo "CHI ${NS}/${CHI} 已存在，BOOTSTRAP 只用在建立 CHI 之前；改用一般模式（不帶 BOOTSTRAP）"; exit 1; fi
  grep -q -i -E 'NotFound|the server doesn.t have a resource type' "$T/err" || { echo "讀 CHI 失敗（不是不存在）：$(head -c 200 "$T/err")"; exit 1; }
  [[ -z ${ROTATE:-} ]] || { echo "BOOTSTRAP 不搭配 ROTATE（CHI 還不存在，沒有舊密碼可換）"; exit 1; }
  [[ -z ${ONLY:-} ]] || { echo "BOOTSTRAP 不搭配 ONLY（CHI 建立時三個帳號的雜湊都要填好）"; exit 1; }
  echo "=== BOOTSTRAP 預檢（CHI ${NS}/${CHI} 不存在；Secret 放 ${SECRET_NS}；CRD ${CRD#$REPO/}）"
  for u in "${USERS[@]}"; do
    ch_=$(crd_hash "$u"); [[ -n $ch_ ]] || { echo "  !! CRD 沒有 ${u}/password_sha256_hex，中止"; exit 1; }
    st_=$(secret_state "$u")
    printf '  %-12s Secret %-26s %s　CRD %s\n' "$u" "$(secret_of "$u")" "$st_" "$([[ $ch_ == "$PLACEHOLDER" ]] && echo 尚未填雜湊 || echo 已有雜湊（會改成 Secret 的）)"
    case $st_ in 有|無) ;; *) echo "  !! 讀 Secret 失敗，中止"; exit 1;; esac
    # 已存在的 Secret 會被沿用：新 cluster 的密碼必須是新產生的，不能是從舊 cluster 搬來的（比對舊 CRD 的雜湊）
    if [[ $st_ == 有 ]]; then
      sh_=$(secret_hash "$u" || true)
      [[ -n $sh_ ]] || { echo "  !! $(secret_of "$u") 讀不到密碼或格式不能用，中止（確認內容，必要時刪掉讓腳本重產）"; exit 1; }
      is_old_hash "$sh_" && { echo "  !! $(secret_of "$u") 的密碼跟舊 cluster 的某個帳號相同（從舊 cluster 搬來的？），中止：刪掉這個 Secret 讓腳本重產"; exit 1; }
    fi
  done
  [[ ${CONFIRM:-} == yes ]] || { echo; echo "（預檢完成，沒有改任何東西。執行：${ENVP}BOOTSTRAP=yes CONFIRM=yes bash scripts/ch-app-users.sh）"; exit 0; }
  step_secrets
  echo; echo "BOOTSTRAP 完成：Secret 已在 ${SECRET_NS}、雜湊已寫入 ${CRD#$REPO/}。接著 kubectl apply 這份 CRD；"
  echo "等 ClickHouse 與 SigNoz migrator 都好了，再不帶 BOOTSTRAP 跑一次 CONFIRM=yes 做登入與權限驗證。"
  exit 0
fi

CONFLICT=0
echo "=== 預檢"
kubectl -n $NS get chi $CHI -o json > "$T/chi.json" || exit 1
for u in "${USERS[@]}"; do
  s=$(secret_of "$u"); st=$(secret_state "$u"); ch_=$(crd_hash "$u"); sh_=$(secret_hash "$u" || true)
  live=$(ruby -rjson -e 'puts JSON.parse(File.read(ARGV[0])).dig("spec","configuration","users").to_h.key?(ARGV[1] + "/password_sha256_hex") ? "已在 CHI" : "不在 CHI"' "$T/chi.json" "$u")
  if [[ $ch_ == "$PLACEHOLDER" || -z $ch_ ]]; then cmp="CRD 尚未填雜湊"
  elif [[ -n $sh_ && $ch_ == "$sh_" ]]; then cmp="CRD 雜湊與 Secret 一致"
  else cmp="!! CRD 雜湊與 Secret 不一致"; fi
  printf '  %-10s Secret %-24s %s　%s　%s\n' "$u" "$s" "$st" "$cmp" "$live"
  # 線上 CHI 有 CRD 沒列的 key（例如 signoz/password、password_double_sha1_hex）：merge patch 不會刪掉它，
  # 同一帳號兩種認證欄位會讓整份 users 設定載入失敗 → 不自動處理，中止讓人確認
  extra=$(ruby -ryaml -rjson -e 'u = ARGV[2]; live = JSON.parse(File.read(ARGV[0])).dig("spec","configuration","users").to_h.keys.select { |k| k.split("/").first == u }
    crd = YAML.load_file(ARGV[1]).dig("spec","configuration","users").keys.select { |k| k.split("/").first == u }; puts((live - crd).join(" "))' "$T/chi.json" "$CRD" "$u")
  [[ -z $extra ]] || { echo "    !! 線上 CHI 有 CRD 沒有的 ${u} 設定：${extra}——先確認來源並從 CHI 移除（或加進 CRD）再跑"; CONFLICT=1; }
  if [[ $st == 有 ]] && kubectl -n $SECRET_NS get secret "$s" -o jsonpath='{.metadata.annotations}' 2>/dev/null | grep -q last-applied-configuration; then
    echo "    !! ${s} 有 kubectl apply 留下的 last-applied annotation（可能含明文密碼）：$KC -n $SECRET_NS annotate secret ${s} kubectl.kubernetes.io/last-applied-configuration-"
  fi
done
for P in "${PODS[@]}"; do echo "  ${P}：uptime $(ch "$P" 'SELECT uptime()') 秒、帳號：$(ch "$P" "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.users ORDER BY name)")"; done
auth_bad=$(ruby -ryaml -e 'auth = %w[password password_sha256_hex password_double_sha1_hex no_password ldap kerberos ssl_certificates ssh_keys http_authentication]
  u = YAML.load_file(ARGV[0]).dig("spec","configuration","users")
  ARGV[1].split.each { |n| a = u.keys.select { |k| k.split("/")[0] == n && auth.include?(k.split("/")[1]) }.map { |k| k.split("/")[1] }
    puts "#{n}: #{a.join(", ")}" unless a == ["password_sha256_hex"] }' "$CRD" "${USERS[*]}")
[[ -z $auth_bad ]] || { echo "  !! CRD 裡每個帳號只能有 password_sha256_hex 一種認證方式（兩種會讓整份 users 設定載入失敗）："; echo "$auth_bad" | sed 's/^/     /'; CONFLICT=1; }
# 這支只推 users，不推 profiles／clusters：CRD 的帳號若引用線上還沒有的 profile，整份 users 設定會載入失敗；
# CRD 給了 REMOTE 但線上 cluster 還沒有 secret，推上去就是借 default 的洞（第二階段順序見 scripts/ch-phase2-verify.sh）。
order_bad=$(ruby -ryaml -rjson -e 'crd = YAML.load_file(ARGV[0]).dig("spec","configuration"); live = JSON.parse(File.read(ARGV[1])).dig("spec","configuration") || {}
  us = ARGV[2].split; lp = (live["profiles"] || {}).keys.map { |k| k.split("/").first }.uniq
  us.each { |u| p = crd["users"]["#{u}/profile"]; puts "#{u} 引用 profile #{p}，線上 CHI 還沒有" if p && p != "default" && !lp.include?(p)
    puts "#{u} 有 REMOTE，但線上 cluster 還沒有 secret" if Array(crd["users"]["#{u}/grants/query"]).any? { |g| g =~ /\bREMOTE\b/ } && !(live["clusters"] || []).all? { |c| c["secret"] } }' "$CRD" "$T/chi.json" "${USERS[*]}")
[[ -z $order_bad ]] || { echo "  !! CRD 與線上的第二階段進度不一致（先依 scripts/ch-phase2-verify.sh 的順序套 2a／2b）："; echo "$order_bad" | sed 's/^/     /'; CONFLICT=1; }
[[ ${CONFIRM:-} == yes ]] || { echo; echo "（預檢完成，沒有改任何東西。執行：${ENVP}${ONLYP}${ROTATE:+ROTATE=$(q "$ROTATE") }CONFIRM=yes bash scripts/ch-app-users.sh）"; exit 0; }
[[ $CONFLICT == 0 ]] || { echo "!! 有上述衝突，中止，沒有改任何東西"; exit 1; }

# 這次執行前就已在 CHI 的帳號（失敗時不能自動移除，服務可能正在用）
NEW_USERS=()
for u in "${USERS[@]}"; do
  ruby -rjson -e 'exit(JSON.parse(File.read(ARGV[0])).dig("spec","configuration","users").to_h.keys.any? { |k| k.split("/").first == ARGV[1] } ? 0 : 1)' "$T/chi.json" "$u" || NEW_USERS+=("$u")
done
UP0=(); for P in "${PODS[@]}"; do UP0+=("$(ch "$P" 'SELECT uptime()')"); done

echo; echo "=== 0. 授權語句語法檢查（pod 內 clickhouse-format；錯一條會讓整份 users 設定載入失敗）"
ruby -ryaml -e 'us = ARGV[1].split; YAML.load_file(ARGV[0]).dig("spec","configuration","users").each { |k, v| puts(Array(v)) if k.end_with?("/grants/query") && us.include?(k.split("/").first) }' "$CRD" "${USERS[*]}" > "$T/grants.txt"
# pod 內逐條：先用 clickhouse-format 正規化（會去掉註解），格式化失敗＝語法錯；
# 正規化後還要符合 users 設定載入器的限制：只能是「GRANT <權限> ON <對象>」，不能 ON CLUSTER、不能授權 role（role 不存在會整份載入失敗）
res=$(kubectl -n $NS exec -i "${PODS[0]}" -c clickhouse -- sh -c '
  while IFS= read -r q; do
    f=$(clickhouse-format --oneline --query "$q TO x" 2>/dev/null) || { echo "SYNTAX	$q"; continue; }
    case "$f" in
      *" ON CLUSTER "*) echo "CLUSTER	$q" ;;
      "GRANT "*" ON "*" TO x") echo "OK	$q" ;;
      *) echo "FORM	$q" ;;
    esac
  done' < "$T/grants.txt") || { echo "!! 語法檢查無法執行，中止（沒有改任何東西）"; exit 1; }
n_ok=$(grep -c '^OK' <<<"$res" || true); n_all=$(wc -l < "$T/grants.txt" | tr -d ' ')
if [[ $n_ok == "$n_all" && $n_all -gt 0 ]]; then echo "  ${n_all} 條全部合法"
else
  grep -v '^OK' <<<"$res" | sed -e 's/^SYNTAX	/    語法錯（一條 GRANT 只能一個對象）：/' -e 's/^CLUSTER	/    不能 ON CLUSTER：/' -e 's/^FORM	/    只能是「GRANT 權限 ON 對象」（不能授權 role、不能自帶 TO）：/'
  echo "   修正 CRD 後再跑（沒有改任何東西）"; exit 1
fi

step_secrets

echo; echo "=== 2. 套用（merge patch，只含 ${USERS[*]} 的 key）"
ruby -ryaml -rjson -e 'u = YAML.load_file(ARGV[0]).dig("spec","configuration","users"); us = ARGV[1].split
  puts JSON.generate({ spec: { configuration: { users: u.select { |k, _| us.include?(k.split("/").first) } } } })' "$CRD" "${USERS[*]}" > "$T/patch.json" || on_fail "產生 patch 失敗"
kubectl -n $NS patch chi $CHI --type=merge --patch-file "$T/patch.json" || on_fail "套用到 CHI 失敗"

login() {  # login <帳號> <host> <查詢>：密碼從 Secret 經 stdin 進 pod 的環境變數，不出現在指令列；回傳整條管線的結束狀態
  ( set -o pipefail
    kubectl -n $SECRET_NS get secret "$(secret_of "$1")" -o jsonpath='{.data.password}' | base64 -d \
      | kubectl -n $NS exec -i "${PODS[0]}" -c clickhouse -- sh -c 'IFS= read -r CLICKHOUSE_PASSWORD; export CLICKHOUSE_PASSWORD; clickhouse-client --host "$1" --user "$2" -q "$3" 2>&1' sh "$2" "$1" "$3" 2>&1 )
}

echo; echo "=== 3. 等熱載入：每個帳號用 Secret 的密碼登入兩顆，全部成功為止（最多 ${WAIT_SEC:-360} 秒）"
ok=0; deadline=$((SECONDS + ${WAIT_SEC:-360}))
while (( SECONDS < deadline )); do
  n=0
  for u in "${USERS[@]}"; do for h in "${HOSTS[@]}"; do
    out=$(login "$u" "$h" "SELECT currentUser()") && [[ $out == "$u" ]] && n=$((n + 1))
  done; done
  [[ $n == $(( ${#USERS[@]} * ${#HOSTS[@]} )) ]] && { ok=1; break; }
  sleep 10
done
if [[ $ok == 1 ]]; then echo "  全部登入成功"
else
  echo "!! ${WAIT_SEC:-360} 秒內沒有全部登入成功（users 設定可能載入失敗）"
  if [[ ${#NEW_USERS[@]} -gt 0 ]]; then
    echo "  這次新建的帳號（${NEW_USERS[*]}）→ 自動從 CHI 移除，避免壞掉的 users 設定留著"; rollback "${NEW_USERS[*]}"
    [[ ${#NEW_USERS[@]} -lt ${#USERS[@]} ]] && echo "  原本就在的帳號沒有移除；若仍登入失敗，查原因：$KC -n $NS exec ${PODS[0]} -c clickhouse -- tail -50 /var/log/clickhouse-server/clickhouse-server.err.log"
  else
    echo "  帳號原本就在（可能有服務在用），不自動移除。查原因：$KC -n $NS exec ${PODS[0]} -c clickhouse -- tail -50 /var/log/clickhouse-server/clickhouse-server.err.log"
  fi
  [[ $ROTATED == 1 ]] && echo "!! 這次有換密碼：Secret 是新的、ClickHouse 可能還是舊雜湊，修好後重跑 ${ENVP}${ONLYP}CONFIRM=yes bash scripts/ch-app-users.sh（不帶 ROTATE）"
  exit 1
fi

echo; echo "=== 4. 驗證（兩顆都測）"
fail=0
for i in "${!PODS[@]}"; do
  up=$(ch "${PODS[$i]}" 'SELECT uptime()')
  [[ $up =~ ^[0-9]+$ && $up -ge ${UP0[$i]} ]] && echo "  ${PODS[$i]}：沒被重啟" || { echo "  !! ${PODS[$i]}：uptime ${up}（被重啟或查不到）"; fail=1; }
done
check() {  # check <帳號> <ok|deny:錯誤碼> <說明> <查詢>；ok 的查詢第一欄必須是 currentUser()；deny 要剛好是指定錯誤碼
  local out code h rc
  for h in "${HOSTS[@]}"; do
    out=$(login "$1" "$h" "$4"); rc=$?; code=$(grep -o -E 'Code: [0-9]+' <<<"$out" | head -1)
    # ok：整條管線正常結束、沒有錯誤碼、第一欄是帳號；deny：剛好是指定的 ClickHouse 錯誤碼且訊息來自伺服器（排除連線／傳輸失敗）
    if [[ $2 == ok && $rc == 0 && -z $code && ${out%%$'\t'*} == "$1" ]] \
       || [[ $2 == deny:* && $code == "Code: ${2#deny:}" && $out == *"DB::Exception"* ]]; then echo "  ✅ $1 @${h} $3"
    else echo "  ❌ $1 @${h} $3：$(head -c 160 <<<"$out" | tr '\n' ' ')"; fail=1; fi
  done
}
# remote() 會先比對允許名單（名單外回 491、根本沒檢查權限），所以用名單內的 host 才測得到「沒有 REMOTE 權限」
REMOTE_Q="SELECT * FROM remote('${BI_HOST}', system.one)"
URL_Q="SELECT * FROM url('https://${BI_HOST}/x', 'TSV', 'x String')"
if has_user signoz; then   # signoz 自第二階段 2b 起有 REMOTE（migrator 需要），不再測 remote() 被拒
  check signoz ok "跨 replica 讀 trace" "SELECT currentUser(), count() FROM signoz_traces.distributed_signoz_index_v3 WHERE timestamp > now() - INTERVAL 5 MINUTE"
  check signoz ok "讀 system.clusters" "SELECT currentUser(), count() FROM system.clusters"
  check signoz deny:497 "url() 被拒（權限，不是名單）" "$URL_Q"
  check signoz deny:497 "讀 query_log 被拒" "SELECT count() FROM system.query_log"
fi
if has_user bi_export; then
  check bi_export ok "讀 system.parts" "SELECT currentUser(), count() FROM system.parts WHERE database = 'signoz_traces'"
  check bi_export deny:497 "讀授權以外的表被拒" "SELECT count() FROM signoz_traces.distributed_signoz_index_v3"
fi
if has_user signoz_query; then   # 面對 SigNoz 使用者：只能讀；寫入／DDL 由授權（497）與 readonly=2 兩道擋
  check signoz_query ok "跨 replica 讀 trace" "SELECT currentUser(), count() FROM signoz_traces.distributed_signoz_index_v3 WHERE timestamp > now() - INTERVAL 5 MINUTE"
  f0=$fail
  check signoz_query ok "readonly＝2" "SELECT currentUser(), getSetting('readonly') = 2 FROM system.one WHERE getSetting('readonly') = 2"
  if [[ $fail != "$f0" ]]; then echo "  ⚠️ readonly 不是 2：跳過會寫入的檢查（避免真的建表／換表）"
  else
  # 不存在的庫（仍符合 signoz_* 授權範圍）：權限檢查在存在檢查之前（本機 25.12 實測 497）；萬一權限錯也只會回 81，不會建出東西
  check signoz_query deny:497 "建表被拒" "CREATE TABLE signoz_ch_app_users_nx.t (x UInt8) ENGINE = Memory"
  # 用不存在的表名：權限檢查在存在檢查之前（本機 25.12 實測仍回 497），萬一權限沒收好也不會真的對調線上的表
  check signoz_query deny:497 "換表（EXCHANGE）被拒" "EXCHANGE TABLES signoz_traces.ch_app_users_check_a AND signoz_traces.ch_app_users_check_b"
  check signoz_query deny:452 "關掉查詢紀錄被拒" "SELECT 1 SETTINGS log_queries = 0"
  check signoz_query deny:452 "解除記憶體上限被拒" "SELECT 1 SETTINGS max_memory_usage = 0"
  fi
  # 只改 SETTINGS、不碰資料，不用放在 readonly 檢查後面（2026-11-12 起）
  check signoz_query ok "trace 查詢寫死的 10 GB 上限可用" "SELECT currentUser() SETTINGS distributed_product_mode = 'allow', max_memory_usage = 10000000000"
  check signoz_query deny:452 "解除帳號合計記憶體上限被拒" "SELECT 1 SETTINGS max_memory_usage_for_user = 0"
  check signoz_query deny:452 "max_untracked_memory 繞過記憶體上限被拒" "SELECT 1 SETTINGS max_untracked_memory = 1000000000000"
  check signoz_query deny:452 "max_execution_time 超過 300 被拒" "SELECT 1 SETTINGS max_execution_time = 605"
  check signoz_query deny:497 "remote() 被拒" "$REMOTE_Q"
  check signoz_query deny:497 "url() 被拒" "$URL_Q"
  check signoz_query deny:497 "讀 query_log 被拒" "SELECT count() FROM system.query_log"
fi
echo
if [[ $fail == 0 ]]; then echo "全部通過。"
else echo "有項目失敗，先不要切換服務；必要時 ${ENVP}ONLY=\"<帳號>\" ROLLBACK=yes bash scripts/ch-app-users.sh"; exit 1; fi
