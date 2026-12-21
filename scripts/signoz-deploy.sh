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
end

docs.select { |d| d.dig("spec", "template", "spec") }.each do |d|
  s = d["spec"]["template"]["spec"]; l = d["spec"]["template"]["metadata"]["labels"] || {}
  ok = s["nodeSelector"] == { "project" => "sre-signoz-clickhouse", "workload" => "signoz" } &&
       l["project"] == "sre-signoz-clickhouse" && l["workload"] == "signoz"
  bad << "#{d["kind"]}/#{d["metadata"]["name"]} 不符 SRE 的 nodeSelector／label 規則" unless ok
end

if bad.empty?
  puts "  ✅ collector 只收 #{want.values.join("／")}、載入的就是這份 ConfigMap、OpAMP 關閉；UI 只用 signoz_query；沒有內建 ClickHouse；pod 都符合 SRE 規則"
  # 給 shell（取自 render，不寫死）：collector ConfigMap 名稱、Deployment 名稱、pod selector
  File.write(ARGV[1], [cm["metadata"]["name"], deps.first["metadata"]["name"], (deps.first.dig("spec", "selector", "matchLabels") || {}).sort.map { |k, v| "#{k}=#{v}" }.join(",")].join("\n") + "\n")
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
{ read -r CM; read -r DEP; read -r SEL; } < "$TMP/cm-name"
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
((post == 0)) || die "部署後檢查沒過（見上）。${rollback}"
echo "完成。"
