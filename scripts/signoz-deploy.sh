#!/usr/bin/env bash
# 新 cluster（sre-internal-eks）SigNoz chart 的唯一部署入口：固定 chart 版本＋固定 values，部署前檢查、列出差異，確認才動手，部署後再核對。
#   要擋的事故：舊 cluster 曾發生「部署後 collector 的 ConfigMap 被換掉、不再從 Kafka consume」。可能的來源有兩個：
#   另外 kubectl apply 一份手寫 ConfigMap（signoz/otel-collector.yaml，舊 topic 名）、helm upgrade 沒帶對 values（變回 chart 預設的 OTLP）。
#   新 cluster 的 collector 設定只有一個來源：sre-internal-eks/signoz-values.yaml → 這支腳本 → helm。不要另外 apply 任何 collector ConfigMap，
#   也不要直接下 helm upgrade（會跳過下面所有檢查）。
#
# 用法（KCTX 必填，所有 kubectl／helm 都帶它）：
#   KCTX=<context> bash scripts/signoz-deploy.sh               檢查＋列出差異（唯讀，不改 cluster）
#   KCTX=<context> CONFIRM=yes bash scripts/signoz-deploy.sh   檢查通過才 helm upgrade --install，之後做部署後檢查（任何一項不符都非零結束）
#   RENDER_ONLY=yes bash scripts/signoz-deploy.sh              只做本機 render＋設定檢查（不連 cluster）
#   VALUES=<檔> 可換 values（測試用）
# 需要：helm（已 helm repo add signoz https://charts.signoz.io）、kubectl、ruby。
set -euo pipefail
cd "$(dirname "$0")/.."
NS=sre-signoz RELEASE=signoz CHART=signoz/signoz VERSION=1.1.2
CH_NS=sre-clickhouse CH_SVC=clickhouse-signoz
die() { echo "!! $*" >&2; exit 1; }
[[ -f ${VALUES:=sre-internal-eks/signoz-values.yaml} ]] || die "找不到 values：$VALUES"
if [[ ${RENDER_ONLY:-} != yes ]]; then
  [[ -n ${KCTX:-} ]] || die "要設 KCTX（例如 KCTX=arn:aws:eks:ap-southeast-1:327006267595:cluster/sre-internal-eks）"
  K=(kubectl --context "$KCTX"); H=(helm --kube-context "$KCTX")
fi
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
# values 快照：render 與 helm upgrade 用同一份內容（檢查到部署之間 values 被改也不會部署到沒檢查過的版本）
cp "$VALUES" "$TMP/values.yaml"; V=$TMP/values.yaml

# 檢查程式：獨立檔＋encoding 註記，不受操作人員 locale 影響（LC_ALL=C 時 ruby -e 遇到中文會 invalid multibyte char）
cat > "$TMP/check.rb" <<'RUBY'
# encoding: utf-8
require "yaml"
docs = YAML.load_stream(File.read(ARGV[0], encoding: "UTF-8")).compact
bad = []
want = { "traces" => "signoz-traces-v1", "logs" => "signoz-logs-v1", "metrics" => "signoz-metrics-v1" }
kinds = docs.map { |d| d["kind"] }
bad << "render 出了 ClickHouse／Keeper 物件（chart 內建的必須關掉）：#{kinds.grep(/ClickHouse/).uniq.join(",")}" if kinds.any? { |k| k =~ /ClickHouse/ }

# collector：ConfigMap 內容
cms = docs.select { |d| d["kind"] == "ConfigMap" && (d["data"] || {}).key?("otel-collector-config.yaml") }
bad << "collector ConfigMap 應剛好一個，實際 #{cms.size} 個" unless cms.size == 1
cm = cms.first
if cm
  c = YAML.load(cm["data"]["otel-collector-config.yaml"])
  rec = (c["receivers"] || {}).keys.sort
  bad << "collector 的 receiver 應剛好是 kafka/traces、kafka/logs、kafka/metrics：#{rec.join(",")}" unless rec == want.keys.map { |s| "kafka/#{s}" }.sort
  want.each do |sig, t|
    r = c.dig("receivers", "kafka/#{sig}")
    (bad << "kafka/#{sig} 不是有效的設定物件：#{r.inspect}"; next) unless r.is_a?(Hash)
    bad << "kafka/#{sig} 的 topics 不是 [#{t}]：#{r.dig(sig, "topics").inspect}" unless r.dig(sig, "topics") == [t]
    (r.keys - ["brokers", sig, "group_id", "initial_offset"]).then { |x| bad << "kafka/#{sig} 有其他訊號或未預期的設定：#{x.join(",")}" unless x.empty? }
  end
  enc = c.dig("service", "telemetry", "logs", "encoding")
  bad << "collector log 格式應為 json（部署後的 Kafka 錯誤檢查靠它）：#{enc.inspect}" unless enc == "json"
  pl = c.dig("service", "pipelines") || {}
  bad << "pipeline 應剛好是 traces、logs、metrics、metrics/meter：#{pl.keys.sort.join(",")}" unless pl.keys.sort == %w[logs metrics metrics/meter traces]
  want.each_key { |sig| bad << "#{sig} pipeline 的 receivers 應只有 kafka/#{sig}：#{pl.dig(sig, "receivers").inspect}" unless pl.dig(sig, "receivers") == ["kafka/#{sig}"] }
  bad << "metrics/meter pipeline 的 receivers 應只有 signozmeter（chart 內部 connector）：#{pl.dig("metrics/meter", "receivers").inspect}" unless pl.dig("metrics/meter", "receivers") == ["signozmeter"]
end

# collector：Deployment 真的載入上面那份 ConfigMap、OpAMP 關閉
deps = docs.select { |d| d["kind"] == "Deployment" && d.dig("spec", "template", "spec", "containers").to_a.any? { |x| x["name"] == "collector" } }
bad << "collector Deployment 應剛好一個，實際 #{deps.size} 個" unless deps.size == 1
if (dep = deps.first) && cm
  ps = dep["spec"]["template"]["spec"]; col = ps["containers"].find { |x| x["name"] == "collector" }
  args = col["args"].to_a
  # 依序解析 --flag=值 與 --flag 值 兩種寫法，取最後生效的值
  #（遇到 -- 停止解析：之後的都不是旗標；--flag 後面沒有值＝無法確認，直接判不合格）
  eff = {}; i = 0
  while i < args.size
    a = args[i].to_s
    break if a == "--"
    if a =~ /\A--(config|manager-config)=(.*)\z/m then (eff[$1] ||= []) << $2
    elsif a =~ /\A--(config|manager-config)\z/
      (bad << "collector 參數 #{a} 後面沒有值"; break) if i + 1 >= args.size
      (eff[$1] ||= []) << args[i + 1].to_s; i += 1
    end
    i += 1
  end
  bad << "collector 的 --config 應剛好一個 /conf/otel-collector-config.yaml：#{eff["config"].inspect}" unless eff["config"] == ["/conf/otel-collector-config.yaml"]
  bad << "collector 最後生效的 --manager-config 不是空值（OpAMP 會打開）：#{eff["manager-config"].inspect}" unless eff["manager-config"]&.last == ""
  mnt = col["volumeMounts"].to_a.find { |m| m["mountPath"] == "/conf" }
  vol = mnt && ps["volumes"].to_a.find { |v| v["name"] == mnt["name"] }
  bad << "collector 的 /conf 沒有掛 ConfigMap #{cm["metadata"]["name"]}" unless vol && vol.dig("configMap", "name") == cm["metadata"]["name"]
  shadow = col["volumeMounts"].to_a.reject { |m| m.equal?(mnt) }.select { |m| m["mountPath"].to_s.sub(%r{/+\z}, "") == "/conf" || m["mountPath"].to_s.start_with?("/conf/") }
  bad << "有其他掛載會蓋掉 /conf 底下的設定檔：#{shadow.map { |m| m["mountPath"] }.join(",")}" unless shadow.empty?
  sel = dep.dig("spec", "selector", "matchLabels") || {}
  bad << "collector Deployment 沒有 selector" if sel.empty?
end

# SigNoz UI：實際使用的 DSN＝chart 由 CLICKHOUSE_* 組成的那個，帳號 signoz_query、密碼取自 clickhouse-signoz-query 的 password
sts = docs.find { |d| d["kind"] == "StatefulSet" && d.dig("spec", "template", "spec", "containers").to_a.any? { |x| x["name"] == "signoz" } }
if sts.nil? then bad << "沒有 SigNoz StatefulSet"
else
  env = sts["spec"]["template"]["spec"]["containers"].find { |x| x["name"] == "signoz" }["env"].to_a.to_h { |e| [e["name"], e] }
  dsn = env.dig("SIGNOZ_TELEMETRYSTORE_CLICKHOUSE_DSN", "value")
  bad << "SigNoz UI 的 DSN 不是 chart 預設組法（帳密可能被繞過）：#{dsn.inspect}" unless dsn == "tcp://$(CLICKHOUSE_USER):$(CLICKHOUSE_PASSWORD)@$(CLICKHOUSE_HOST):$(CLICKHOUSE_PORT)"
  bad << "SigNoz UI 的 CLICKHOUSE_USER 不是 signoz_query：#{env.dig("CLICKHOUSE_USER", "value").inspect}" unless env.dig("CLICKHOUSE_USER", "value") == "signoz_query"
  ref = env.dig("CLICKHOUSE_PASSWORD", "valueFrom", "secretKeyRef") || {}
  bad << "SigNoz UI 的 CLICKHOUSE_PASSWORD 應取自 clickhouse-signoz-query 的 password：#{ref.inspect}" unless ref["name"] == "clickhouse-signoz-query" && ref["key"] == "password"
  # root 帳號（v0.156.0 原始碼＋本機實測）：沒指定 org ID 會用名稱 "default" 找 org，找不到就另建新 org；email／密碼只能來自 Secret
  ef = sts["spec"]["template"]["spec"]["containers"].find { |x| x["name"] == "signoz" }["envFrom"].to_a
  root_on = env.dig("SIGNOZ_USER_ROOT_ENABLED", "value")
  %w[SIGNOZ_USER_ROOT_ENABLED SIGNOZ_USER_ROOT_ORG_ID].each { |k| bad << "#{k} 要直接寫值（不可用 valueFrom，render 檢查不到）" if env.key?(k) && !env[k].key?("value") }
  root_keys = env.keys.grep(/\ASIGNOZ_USER_ROOT_/) - %w[SIGNOZ_USER_ROOT_ENABLED SIGNOZ_USER_ROOT_ORG_ID]
  bad << "#{root_keys.join(", ")} 不能寫在 values 的 env（email／密碼只放 Secret signoz-root-user；org 只用 ID 指定）" unless root_keys.empty?
  if root_on == "true"
    root_org = env.dig("SIGNOZ_USER_ROOT_ORG_ID", "value").to_s
    bad << "SIGNOZ_USER_ROOT_ORG_ID 要是現有 org 的 UUID（沒指定或指錯會另建新 org）：#{root_org.inspect}" unless root_org =~ /\A\h{8}-\h{4}-\h{4}-\h{4}-\h{12}\z/
    ok_ef = ef.size == 1 && ef.first.keys == ["secretRef"] && ef.first["secretRef"]["name"] == "signoz-root-user" && ef.first["secretRef"]["optional"] != true
    bad << "root 開啟時 envFrom 應剛好一個 secretRef signoz-root-user（不可 optional、不可 prefix）：#{ef.inspect}" unless ok_ef
  elsif root_on.nil? || root_on == "false"
    root_org = ""
    bad << "root 沒開時不該有 envFrom：#{ef.inspect}" unless ef.empty?
  else bad << "SIGNOZ_USER_ROOT_ENABLED 只能是 true 或 false：#{root_on.inspect}"
  end
end

# 對外入口：只能有一個 Ingress（signoz → signoz:8080），走 SRE 的 haproxy-ingress；https 由 SRE 前端處理
ings = docs.select { |d| d["kind"] == "Ingress" }
host = nil
if ings.size != 1 then bad << "Ingress 應該剛好 1 個（signoz），render 出 #{ings.size} 個：#{ings.map { |d| d["metadata"]["name"] }.join(",")}"
else
  ing = ings.first; sp = ing["spec"] || {}; raw = ing.dig("metadata", "annotations") || {}
  # haproxytech 的 annotation 三種前綴等價（haproxy.org/、haproxy.com/、ingress.kubernetes.io/）→ 先正規化，同一個設定不准出現兩次
  pre = %r{\A(haproxy\.org|haproxy\.com|ingress\.kubernetes\.io)/}
  ann = {}
  bad << "Ingress 不該有 helm.sh/ annotation（hook 物件不會隨 release 部署）：#{raw.keys.grep(%r{\Ahelm\.sh/}).join(", ")}" if raw.keys.any? { |k| k.start_with?("helm.sh/") }
  bad << "Ingress 不該用舊式 kubernetes.io/ingress.class annotation（用 spec.ingressClassName）" if raw.key?("kubernetes.io/ingress.class")
  bad << "Ingress 的 annotation 值都要是字串（數字或布林要加引號），這些不是：#{raw.reject { |_, v| v.is_a?(String) }.keys.join(", ")}" unless raw.values.all? { |v| v.is_a?(String) }
  raw.each do |k, v|
    next unless k =~ pre
    n = k.sub(pre, "")
    bad << "Ingress 的 annotation #{n} 重複出現（不同前綴等價，哪個生效不確定）：#{raw.keys.grep(/\/#{Regexp.escape(n)}\z/).join(", ")}" if ann.key?(n)
    ann[n] = v.to_s
  end
  bad << "Ingress 的 ingressClassName 要是 haproxy（SRE 的 haproxy-ingress），現在是 #{sp["ingressClassName"].inspect}" unless sp["ingressClassName"] == "haproxy"
  bad << "Ingress 不該有 tls（https 由 SRE 前端處理）" if sp["tls"]
  bad << "Ingress 不該有 defaultBackend（會接走 haproxy 上沒對到 host 的流量）" if sp["defaultBackend"]
  bad << "Ingress 不該加 ssl-redirect（任何前綴；前端用 http 轉進來，會無限轉址）" if ann.key?("ssl-redirect")
  ts = ann["timeout-server"]
  secs = ts =~ /\A(\d+)(ms|s|m|h)?\z/ ? $1.to_i * { "ms" => 0.001, "s" => 1, nil => 0.001, "m" => 60, "h" => 3600 }[$2] : nil
  if ts.nil? then bad << "Ingress 少了 haproxy.org/timeout-server（haproxy-ingress 預設 50 秒，長查詢會 504）"
  elsif secs.nil? || secs < 295 || secs * 1000 > 2_147_483_647 then bad << "Ingress 的 timeout-server（#{ts}）要 ≥ 295 秒（SigNoz 查詢上限 290 秒），且不超過 HAProxy 上限（約 24.8 天）"
  end
  rules = sp["rules"].to_a
  if rules.size != 1 then bad << "Ingress 應該只有 1 個 host，現在 #{rules.size} 個"
  else
    host = rules.first["host"].to_s
    bad << "Ingress host 不合法（不能是萬用字元或空的、總長 ≤ 253、每段 ≤ 63）：#{host.inspect}" unless host =~ /\A([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}\z/ && host.size <= 253
    paths = rules.first.dig("http", "paths").to_a
    bk = paths.first && paths.first.dig("backend", "service")
    bad << "Ingress 應該只有 path / (Prefix) → signoz:8080：#{paths.inspect}" unless paths.size == 1 && paths.first["path"] == "/" && paths.first["pathType"] == "Prefix" && bk && bk["name"] == "signoz" && bk.dig("port", "number") == 8080
  end
  # Ingress 指向的 Service 要真的有 8080（chart 允許 Service port 與 Ingress port 分開設）
  svc = docs.find { |d| d["kind"] == "Service" && d.dig("metadata", "name") == "signoz" }
  bad << "render 的 Service/signoz 沒有 TCP 8080（Ingress 指向 signoz:8080 會找不到 backend）" unless svc && svc.dig("spec", "ports").to_a.any? { |pt| pt["port"] == 8080 && (pt["protocol"] || "TCP") == "TCP" }
end
# 三個對外網址都要是 https://<Ingress host>（SSO 的 allowed_origins、告警連結都靠它）
if sts && host
  want_url = "https://#{host}"
  %w[SIGNOZ_GLOBAL_EXTERNAL__URL SIGNOZ_GLOBAL_ALLOWED__ORIGINS SIGNOZ_ALERTMANAGER_SIGNOZ_EXTERNAL__URL].each do |k|
    v = env.dig(k, "value")
    bad << "#{k} 應為 #{want_url}（跟 Ingress host 一致），現在是 #{v.inspect}" unless v == want_url
  end
end

docs.select { |d| d.dig("spec", "template", "spec") }.each do |d|
  s = d["spec"]["template"]["spec"]; l = d["spec"]["template"]["metadata"]["labels"] || {}
  ok = s["nodeSelector"] == { "project" => "sre-signoz-clickhouse", "workload" => "signoz" } &&
       l["project"] == "sre-signoz-clickhouse" && l["workload"] == "signoz"
  bad << "#{d["kind"]}/#{d["metadata"]["name"]} 不符 SRE 的 nodeSelector／label 規則" unless ok
end

if bad.empty?
  puts "  ✅ collector 只收 #{want.values.join("／")}、載入的就是這份 ConfigMap、OpAMP 關閉；UI 只用 signoz_query；沒有內建 ClickHouse；pod 都符合 SRE 規則；入口 Ingress（haproxy）https://#{host} → signoz:8080#{root_org.empty? ? "" : "；root 帳號指定 org #{root_org}、email／密碼來自 Secret signoz-root-user"}"
  # 給 shell（取自 render，不寫死）：collector ConfigMap 名稱、Deployment 名稱、pod selector
  File.write(ARGV[1], [cm["metadata"]["name"], deps.first["metadata"]["name"], (deps.first.dig("spec", "selector", "matchLabels") || {}).sort.map { |k, v| "#{k}=#{v}" }.join(","), host, root_org].join("\n") + "\n")
else
  bad.each { |b| puts "  ❌ #{b}" }; exit 1
end
RUBY
# cmdata.rb render|live <檔> <ConfigMap 名稱>：ConfigMap 的全部 data key 轉成可比對的文字（render＝helm template 輸出、live＝kubectl get -o yaml）
cat > "$TMP/cmdata.rb" <<'RUBY'
# encoding: utf-8
require "yaml"
mode, file, name = ARGV
txt = File.read(file, encoding: "UTF-8")
d = case mode
    when "render" then YAML.load_stream(txt).compact.find { |x| x["kind"] == "ConfigMap" && x["metadata"]["name"] == name } or abort "render 裡沒有 ConfigMap #{name}"
    when "live" then YAML.load(txt) or abort "讀不到線上 ConfigMap #{name}"
    else abort "mode 要是 render 或 live" end
# 排序後的 JSON（每個 key 一行）：保留字串邊界與結尾換行（puts 會替沒有換行的值補換行，|- 與 | 會比不出來）
require "json"
(d["data"] || {}).sort.each { |k, v| puts JSON.generate([k, v]) }
RUBY

echo "=== 1. render（${CHART} ${VERSION}、${VALUES}）與設定檢查"
helm template "$RELEASE" "$CHART" --version "$VERSION" -n "$NS" -f "$V" > "$TMP/render.yaml" \
  || die "helm template 失敗（helm repo add signoz https://charts.signoz.io && helm repo update signoz）"
ruby "$TMP/check.rb" "$TMP/render.yaml" "$TMP/cm-name" || die "設定檢查沒過，不部署"
{ read -r CM; read -r DEP; read -r SEL; read -r UI_HOST; read -r ROOT_ORG; } < "$TMP/cm-name"
ruby "$TMP/cmdata.rb" render "$TMP/render.yaml" "$CM" > "$TMP/cm.new" || die "取 render 的 collector ConfigMap 失敗"
[[ ${RENDER_ONLY:-} == yes ]] && { echo "（RENDER_ONLY：不連 cluster）"; exit 0; }

# kget <輸出檔> <kubectl get 參數…>：0＝取得、1＝NotFound；其他錯誤（context 錯、憑證過期、RBAC）直接中止並顯示原因
kget() {
  local out=$1; shift
  if "${K[@]}" get "$@" > "$out" 2> "$TMP/kget.err"; then return 0; fi
  grep -q '(NotFound)' "$TMP/kget.err" && return 1
  cat "$TMP/kget.err" >&2; die "kubectl get $* 失敗（不是 NotFound，見上）"
}

echo "=== 2. cluster 前置條件（唯讀；Secret 用預設表格輸出＝伺服器只回 metadata，不取內容）"
pre=0
for s in clickhouse-signoz clickhouse-signoz-query; do
  kget /dev/null -n "$NS" secret "$s" && echo "  ✅ Secret ${NS}/${s}" || { echo "  ❌ 沒有 Secret ${NS}/${s}（scripts/ch-app-users.sh BOOTSTRAP 建的）"; pre=1; }
done
kget /dev/null -n "$CH_NS" svc "$CH_SVC" -o name && echo "  ✅ Service ${CH_NS}/${CH_SVC}" || { echo "  ❌ 沒有 Service ${CH_NS}/${CH_SVC}（values 的 externalClickhouse.host 會連不到）"; pre=1; }
kget /dev/null storageclass signoz-gp3 -o name && echo "  ✅ StorageClass signoz-gp3" || { echo "  ❌ 沒有 StorageClass signoz-gp3"; pre=1; }
# orgs <輸出檔>：在 signoz-0 裡問 SigNoz 有哪些 org（GET /api/v2/sessions/context：免登入、唯讀；假 email 只用來取 org 清單），每行一個 org id
orgs() {
  "${K[@]}" -n "$NS" exec signoz-0 -c signoz -- wget -qO- -T 10 'http://localhost:8080/api/v2/sessions/context?email=org-check%40example.com&ref=http%3A%2F%2Flocalhost%3A8080' > "$1.json" 2> "$TMP/orgs.err" || return 1
  ruby -rjson -e 'j = JSON.parse(File.read(ARGV[0])); abort "回應不是 success：#{j.inspect[0, 200]}" unless j["status"] == "success"
    puts j.dig("data", "orgs").to_a.map { |o| o["id"] }.sort' "$1.json" > "$1" 2>> "$TMP/orgs.err"
}
if [[ -n $ROOT_ORG ]]; then
  # Secret 只讀鍵名（不印值）：要剛好這兩個鍵——缺鍵 signoz 起不來；多的 SIGNOZ_* 鍵會繞過上面的 render 檢查直接改 SigNoz 設定
  if kget "$TMP/rootkeys" -n "$NS" secret signoz-root-user -o go-template='{{range $k, $v := .data}}{{$k}}{{"\n"}}{{end}}'; then
    if [[ $(cat "$TMP/rootkeys") == $'SIGNOZ_USER_ROOT_EMAIL\nSIGNOZ_USER_ROOT_PASSWORD' ]]; then echo "  ✅ Secret ${NS}/signoz-root-user（鍵：SIGNOZ_USER_ROOT_EMAIL、SIGNOZ_USER_ROOT_PASSWORD）"
    else echo "  ❌ Secret ${NS}/signoz-root-user 的鍵應剛好是 SIGNOZ_USER_ROOT_EMAIL、SIGNOZ_USER_ROOT_PASSWORD，現在是：$(paste -sd, - < "$TMP/rootkeys")（用 scripts/signoz-root-secret.sh 重建）"; pre=1; fi
  else echo "  ❌ 沒有 Secret ${NS}/signoz-root-user（root 的 email／密碼；用 KCTX=… bash scripts/signoz-root-secret.sh 建）"; pre=1; fi
  # 「全新安裝」以 release 不存在判斷：release 在但 signoz-0 不在（被驅逐、手動刪）時不能略過 org 檢查
  "${H[@]}" -n "$NS" list --filter "^${RELEASE}\$" -q > "$TMP/rel-exists" || die "helm list 失敗"
  if kget /dev/null -n "$NS" pod signoz-0 -o name; then
    if orgs "$TMP/orgs"; then
      if [[ $(cat "$TMP/orgs") == "$ROOT_ORG" ]]; then echo "  ✅ 線上只有一個 org，就是 values 指定給 root 的 ${ROOT_ORG}"
      else echo "  ❌ values 指定給 root 的 org（${ROOT_ORG}）跟線上不符（線上：$(paste -sd, - < "$TMP/orgs")）：部署後 SigNoz 會另建新 org"; pre=1; fi
    else echo "  ❌ 問不到線上的 org（kubectl exec signoz-0 失敗；signoz-0 要在跑）：$(head -c 300 "$TMP/orgs.err")"; pre=1; fi
  elif [[ -s $TMP/rel-exists ]]; then echo "  ❌ release ${RELEASE} 存在但 signoz-0 不在：無法確認 org（等 signoz-0 起來再跑；signoz-0 因 root Secret 起不來時見 scripts/signoz-root-secret.sh 的 SKIP_LIVE_CHECK）"; pre=1
  else echo "  ⚠️  還沒有 release／signoz-0（全新安裝）：SigNoz 會以 org ${ROOT_ORG} 建立第一個 org 與 root 帳號"; fi
fi
((pre == 0)) || die "前置條件不齊"

echo "=== 3. 與線上的差異"
"${H[@]}" -n "$NS" list --filter "^${RELEASE}\$" -o json > "$TMP/rel.json" || die "helm list 失敗"
cur_rev=$(ruby -rjson -e 'r = JSON.parse(File.read(ARGV[0])).first; puts r ? "#{r["revision"]} #{r["chart"]} #{r["status"]}" : ""' "$TMP/rel.json")
cm_drift=0
if [[ -z $cur_rev ]]; then
  echo "  （release ${RELEASE} 還不存在：這次是全新安裝，會建立：）"
  ruby -ryaml -e 'YAML.load_stream(File.read(ARGV[0])).compact.each { |d| puts "    #{d["kind"]}/#{d["metadata"]["name"]}" }' "$TMP/render.yaml"
  rollback="首次安裝失敗：看 pods／job 狀態，必要時 helm --kube-context \"${KCTX}\" -n ${NS} uninstall ${RELEASE}（PVC 會留下）"
else
  echo "  目前 release：revision ${cur_rev%% *}（${cur_rev#* }）"
  "${H[@]}" -n "$NS" history "$RELEASE" -o json > "$TMP/hist.json" || die "helm history 失敗"
  good=$(ruby -rjson -e 'h = JSON.parse(File.read(ARGV[0])).select { |r| %w[deployed superseded].include?(r["status"]) }; puts h.map { |r| r["revision"].to_i }.max' "$TMP/hist.json")
  if [[ -n $good ]]; then rollback="退回最後成功的版本：helm --kube-context \"${KCTX}\" -n ${NS} rollback ${RELEASE} ${good}"
  else rollback="這個 release 還沒有成功部署過：看 pods／job 狀態，必要時 helm --kube-context \"${KCTX}\" -n ${NS} uninstall ${RELEASE}（PVC 會留下）"; fi
  # collector ConfigMap 單獨比（全部 data key；最常出事的地方）
  if kget "$TMP/live-cm.yaml" -n "$NS" configmap "$CM" -o yaml; then ruby "$TMP/cmdata.rb" live "$TMP/live-cm.yaml" "$CM" > "$TMP/cm.live" || die "解析線上 ConfigMap 失敗"
  else echo "  ⚠️  線上沒有 ConfigMap ${CM}"; : > "$TMP/cm.live"; fi
  rc=0; diff -u "$TMP/cm.live" "$TMP/cm.new" > "$TMP/cm.diff" || rc=$?
  case $rc in
    0) echo "  ✅ collector 設定（${CM}）與線上相同";;
    1) echo "  ⚠️  collector 設定（${CM}）會改變（部署後會重啟 collector，確保載入新設定）："; sed 's/^/    /' "$TMP/cm.diff"; cm_drift=1;;
    *) die "比對 collector 設定失敗（diff 結束碼 ${rc}）";;
  esac
  # 其餘物件用 kubectl diff（不含 migrator Job：名稱帶 revision 每次都新；不含已單獨比過的 collector ConfigMap）
  ruby -ryaml -e 'docs = YAML.load_stream(File.read(ARGV[0])).compact.reject { |d| d["kind"] == "Job" || (d["kind"] == "ConfigMap" && d["metadata"]["name"] == ARGV[2]) }
    File.write(ARGV[1], docs.map { |d| YAML.dump(d) }.join)' "$TMP/render.yaml" "$TMP/rest.yaml" "$CM"
  rc=0; "${K[@]}" -n "$NS" diff -f "$TMP/rest.yaml" > "$TMP/rest.diff" 2>&1 || rc=$?
  case $rc in
    0) echo "  ✅ 其他物件與線上相同";;
    1) echo "  其他物件的差異："; sed 's/^/    /' "$TMP/rest.diff";;
    *) cat "$TMP/rest.diff"; die "kubectl diff 失敗（結束碼 ${rc}）";;
  esac
fi

if [[ ${CONFIRM:-} != yes ]]; then echo; echo "（沒有 CONFIRM=yes：只檢查、不部署。確認差異沒問題後加 CONFIRM=yes 重跑）"; exit 0; fi

echo "=== 4. helm upgrade --install（values 用上面檢查過的快照）"
T0=$(date -u +%Y-%m-%dT%H:%M:%SZ)   # 部署後用來判斷 signoz-0 這次有沒有重啟
"${H[@]}" upgrade --install "$RELEASE" "$CHART" --version "$VERSION" -n "$NS" -f "$V" --wait --wait-for-jobs --timeout 15m \
  || die "helm 失敗。${rollback}"

echo "=== 5. 部署後檢查"
post=0
pfail() { echo "  ❌ $*"; post=1; }
# 這裡起 cluster 已經變更：任何錯誤都走到最後的統一失敗處理（附退回指令），不用 die
pget() {  # pget <輸出檔> <kubectl get 參數…>：成功 0；失敗記下原因回 1
  "${K[@]}" get "${@:2}" > "$1.tmp" 2> "$TMP/pget.err" && { mv "$1.tmp" "$1"; return 0; }
  pfail "kubectl get ${*:2} 失敗：$(head -c 300 "$TMP/pget.err")"; return 1
}
# 線上 ConfigMap 被手動改過時，chart 的 checksum/config 來自 render、pod template 不變 → helm 不會讓 collector 重新載入，要自己重啟
if ((cm_drift)); then
  if "${K[@]}" -n "$NS" rollout restart "deployment/${DEP}" && "${K[@]}" -n "$NS" rollout status "deployment/${DEP}" --timeout 10m; then
    echo "  ✅ collector 已重啟並完成 rollout（部署前線上設定與 render 不同）"
  else pfail "collector 重啟／rollout 失敗"; fi
fi
"${K[@]}" -n "$NS" get pods -l "app.kubernetes.io/instance=${RELEASE}" -o wide || pfail "列 pods 失敗"
if pget "$TMP/live-cm.yaml" -n "$NS" configmap "$CM" -o yaml; then
  if ruby "$TMP/cmdata.rb" live "$TMP/live-cm.yaml" "$CM" > "$TMP/cm.live"; then
    if diff -q "$TMP/cm.live" "$TMP/cm.new" >/dev/null; then echo "  ✅ 線上 collector ConfigMap（全部 key）＝這份 values 的 render"
    else pfail "線上 collector ConfigMap 與 render 不同（有其他東西改了它？）"; diff -u "$TMP/cm.live" "$TMP/cm.new" | sed 's/^/    /' || true; fi
  else pfail "解析線上 ConfigMap 失敗"; fi
fi
# collector log：依 render 的 selector 逐一 pod 取「近 10 分鐘全部」log；每個都要拿得到、非空，以 JSON 解析找 Kafka 相關的 error／warn
cat > "$TMP/logcheck.rb" <<'RUBY'
# encoding: utf-8
require "json"
bad = 0; hits = []
File.foreach(ARGV[0], encoding: "UTF-8") do |l|
  j = (JSON.parse(l) rescue (bad += 1; next))
  next unless j.is_a?(Hash) && %w[error warn].include?(j["level"].to_s.downcase)
  hits << l.strip[0, 300] if l =~ /kafka|consum|partition|broker/i
end
abort "非 JSON 的 log 行 #{bad} 行（log 格式不是 json？）" if bad > 0
hits.last(10).each { |h| puts "    #{h}" }
exit(hits.empty? ? 0 : 3)
RUBY
if pget "$TMP/pods.txt" -n "$NS" pods -l "$SEL" -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'; then
  [[ -s $TMP/pods.txt ]] || pfail "找不到 collector pod（selector ${SEL}）"
  while IFS= read -r pod; do
    [[ -n $pod ]] || continue
    if ! "${K[@]}" -n "$NS" logs "$pod" -c collector --since=10m > "$TMP/log.$pod" 2> "$TMP/log.err"; then pfail "讀不到 ${pod} 的 log：$(head -c 300 "$TMP/log.err")"; continue; fi
    [[ -s $TMP/log.$pod ]] || { pfail "${pod} 近 10 分鐘沒有 log，無法確認"; continue; }
    rc=0; ruby "$TMP/logcheck.rb" "$TMP/log.$pod" > "$TMP/hits.$pod" 2> "$TMP/rb.err" || rc=$?
    case $rc in
      0) echo "  ✅ ${pod}：近 10 分鐘沒有 Kafka 相關的 error／warn";;
      3) pfail "${pod} 有 Kafka 相關錯誤："; cat "$TMP/hits.$pod";;
      *) pfail "${pod} 的 log 檢查失敗：$(head -c 200 "$TMP/rb.err")";;
    esac
  done < "$TMP/pods.txt"
fi
# 入口：Ingress 有沒有被 haproxy-ingress 接手（ADDRESS 是 haproxy 的 NLB）；從辦公室實連要等 SRE 的 DNS／前端／NetworkPolicy
if pget "$TMP/ing.json" -n "$NS" ingress signoz -o json; then
  # 讀完整 rules（jsonpath 投影會漏掉沒有 host 的規則）；status 陣列可能不存在或是空的
  if ruby -rjson -e 'j = JSON.parse(File.read(ARGV[0])); hs = j.dig("spec", "rules").to_a.map { |r| r["host"].to_s }
      a = j.dig("status", "loadBalancer", "ingress").to_a.map { |x| x["hostname"] || x["ip"] }.compact
      puts [hs.join(","), a.join(",")].join("	")' "$TMP/ing.json" > "$TMP/ing.txt" 2> "$TMP/ing.err"; then
    ih=$(cut -f1 "$TMP/ing.txt"); ia=$(cut -f2 "$TMP/ing.txt")
    echo "  Ingress signoz 線上：rules host＝「${ih}」，ADDRESS＝「${ia:-（還沒有）}」"
    if [[ $ih != "$UI_HOST" ]]; then pfail "線上 Ingress signoz 的規則應該只有一條、host ${UI_HOST}（空白＝沒有 host 的規則，會接走其他網域的流量）"
    elif [[ -z $ia ]]; then echo "  ⚠️  還沒有 ADDRESS（haproxy-ingress 可能還沒同步，稍後 kubectl get ingress -n ${NS} signoz 再看）"
    else echo "  ✅ Ingress signoz：https://${ih} → ${ia}（辦公室實連要等 SRE：DNS／前端、NetworkPolicy haproxy-controller → 8080）"; fi
  else pfail "解析線上 Ingress 失敗：$(head -c 200 "$TMP/ing.err")"; fi
fi
# root 帳號：signoz 啟動後非同步對齊（失敗每 10 秒重試、不會讓 pod 失敗）→ 看 log 的結果，再確認 org 沒有多出來
if [[ -n $ROOT_ORG ]]; then
  r=""
  for _ in $(seq 1 18); do
    if "${K[@]}" -n "$NS" logs signoz-0 -c signoz > "$TMP/sz.log" 2> "$TMP/szlog.err"; then
      grep -q 'root user reconciliation completed successfully' "$TMP/sz.log" && { r=ok; break; }
      grep -q 'root user reconciliation failed' "$TMP/sz.log" && r=fail
    fi
    sleep 5
  done
  st=$("${K[@]}" -n "$NS" get pod signoz-0 -o 'jsonpath={.status.containerStatuses[?(@.name=="signoz")].state.running.startedAt}' 2> /dev/null) || st=""
  if [[ -n $st && $st < $T0 ]]; then
    echo "  ⚠️  signoz-0 這次沒有重啟（啟動於 ${st}，values 沒變 helm 不會重啟）：root 用的是它上次啟動時的 Secret 內容；剛改過 Secret 的話要 rollout restart（見 scripts/signoz-root-secret.sh 最後的提示）"
  fi
  case $r in
    ok) echo "  ✅ root 帳號已對齊 signoz-0 啟動時的 Secret signoz-root-user（email／密碼）";;
    fail) pfail "root 帳號對齊失敗（SigNoz 會每 10 秒重試）：$(grep 'root user reconciliation failed' "$TMP/sz.log" | tail -1 | ruby -rjson -ne 'puts((JSON.parse($_)["exception.message"] rescue $_[0, 300]))')";;
    *) pfail "90 秒內 signoz-0 的 log 沒有 root 帳號對齊結果$( [[ -s $TMP/szlog.err ]] && echo "（讀 log 失敗：$(head -c 200 "$TMP/szlog.err")）")";;
  esac
  if orgs "$TMP/orgs"; then
    [[ $(cat "$TMP/orgs") == "$ROOT_ORG" ]] && echo "  ✅ 線上仍只有一個 org（${ROOT_ORG}）" \
      || pfail "線上 org 變成：$(paste -sd, - < "$TMP/orgs")（應只有 ${ROOT_ORG}；多出來的 org 是 root 設定建的）"
  else pfail "部署後問不到線上的 org：$(head -c 300 "$TMP/orgs.err")"; fi
fi
((post == 0)) || die "部署後檢查沒過（見上）。${rollback}"
echo "完成。"
