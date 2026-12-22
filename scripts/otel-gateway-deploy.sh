#!/usr/bin/env bash
# 新 cluster（sre-internal-eks）otel-gateway 的唯一部署入口：repo 的 otel-gateway-chart＋sre-internal-eks/otel-gateway-values.yaml，
# 部署前檢查 render、列出差異，確認才動手，部署後核對。不要直接下 helm upgrade、也不要另外 apply gateway 的 ConfigMap。
#
# 用法（KCTX 必填，所有連 cluster 的 kubectl／helm 都帶它）：
#   KCTX=<context> bash scripts/otel-gateway-deploy.sh                       檢查＋列出差異（唯讀）
#   KCTX=<context> CONFIRM=yes bash scripts/otel-gateway-deploy.sh           檢查通過才 helm upgrade --install，之後做部署後檢查
#     這次會刪掉上一版有的物件（例如把 NLB 關掉）時，另外要加 ALLOW_DELETE=yes，否則拒絕部署。
#     FORCE_CONFLICTS=yes：helm 4 用 server-side apply，有人在 helm 之外改過的欄位（例如 SRE 在 Rancher 編輯）歸別人管，
#       要改成不同的值會 conflict 失敗。看過 3c 的差異、確定要以 repo 為準時加這個，helm 會蓋掉並拿回這些欄位（只有 helm 4 有）。
#   KCTX=<context> CONFIRM=yes SMOKE=yes bash scripts/otel-gateway-deploy.sh  另外經 port-forward 送一筆測試 span（帶 CDN header 8.8.8.8），
#       到 ClickHouse 確認落地且 GeoIP 查出 US——驗證 mmdb 下載、Kafka、collector 整條路。會留下一筆 service.name=official-web、
#       name=gw-deploy-smoke 的 span（30 天後 TTL 清掉）；正式切流量後少用。也可不加 CONFIRM，只對已部署的跑 SMOKE。
#     SMOKE_VIA=ingress：改成 port-forward 到 SRE 的 haproxy-ingress（帶 Ingress 的 Host），驗證 haproxy → gateway 這段
#       （Ingress 規則、NetworkPolicy、by-connecting-ip header 有沒有被原樣轉送）。需要 haproxy-controller namespace 的 port-forward 權限。
#     SMOKE_VIA=url SMOKE_URL=https://otel.figoogoo.com：不 port-forward，直接打這個網址（SRE 的入口／CDN），一樣到新 cluster 的
#       ClickHouse 確認落地＝證明這個入口真的接到新 cluster。SMOKE_RESOLVE=<IP> 繞過 DNS 直連該 IP（同綁 hosts），
#       SMOKE_INSECURE=yes 不驗憑證（直連源站時憑證通常對不上）。
#   RENDER_ONLY=yes bash scripts/otel-gateway-deploy.sh                     只做本機 render＋設定檢查（不連 cluster，不需 KCTX）
#   VALUES=<檔> 可換 values（測試用，相對路徑以 repo 根目錄為準）；SMOKE_PORT 改本機 port（預設 34318；不用 24318，那是本機 harness 的 chnv-gateway）
# 需要：helm、kubectl、ruby、curl。
set -euo pipefail
export RUBYOPT="-Ku${RUBYOPT:+ $RUBYOPT}"
cd "$(dirname "$0")/.."
NS=sre-signoz RELEASE=otel-gateway CHART_DIR=otel-gateway-chart
HAPROXY_NS=haproxy-controller HAPROXY_SVC=haproxy-ingress-kubernetes-ingress   # SRE 的 haproxy-ingress（ingressClass haproxy）
SA=signoz-geoip-reader CH_NS=sre-clickhouse CH_POD=chi-signoz-cluster-0-0-0
die() { echo "!! $*" >&2; exit 1; }
[[ -f ${VALUES:=sre-internal-eks/otel-gateway-values.yaml} ]] || die "找不到 values：$VALUES"
case ${SMOKE_VIA:=service} in service|ingress) ;; url) [[ ${SMOKE_URL:-} =~ ^https?://[A-Za-z0-9.-]+(:[0-9]+)?/?$ ]] || die "SMOKE_VIA=url 要 SMOKE_URL=http(s)://主機[:port]（不含路徑）";;
  *) die "SMOKE_VIA 只能是 service、ingress 或 url";; esac
[[ -z ${SMOKE_RESOLVE:-} || ($SMOKE_VIA == url && $SMOKE_RESOLVE =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$) ]] || die "SMOKE_RESOLVE 要是 IPv4，且只能跟 SMOKE_VIA=url 一起用"
if [[ ${RENDER_ONLY:-} != yes ]]; then
  [[ -n ${KCTX:-} ]] || die "要設 KCTX（例如 KCTX=arn:aws:eks:ap-southeast-1:327006267595:cluster/sre-internal-eks）"
  K=(kubectl --context "$KCTX"); H=(helm --kube-context "$KCTX")
fi
TMP=$(mktemp -d); PF_PID=""
trap 'if [[ -n $PF_PID ]]; then kill "$PF_PID" 2>/dev/null || true; fi; rm -rf "$TMP"' EXIT
# chart 與 values 快照：render 與 helm upgrade 用同一份內容（中途改了檔案也不會部署到沒檢查過的版本）。helm package／template 只在本機執行。
cp "$VALUES" "$TMP/values.yaml"; V=$TMP/values.yaml
helm package "$CHART_DIR" -d "$TMP" > /dev/null || die "helm package ${CHART_DIR} 失敗"
CHART=$(ls "$TMP"/otel-gateway-*.tgz)

cat > "$TMP/check.rb" <<'RUBY'
# encoding: utf-8
# check.rb <render.yaml> <物件清單輸出檔> <SA 名稱>
require "yaml"; require "ipaddr"; require "pathname"
docs = YAML.load_stream(File.read(ARGV[0], encoding: "UTF-8")).compact
bad = []
sigs = %w[traces logs metrics]
brokers = ["kafka-bootstrap.kafka.svc.cluster.local:9093"]
mmdb_name = "[A-Za-z0-9_-][A-Za-z0-9._-]*\\.mmdb"
geo_src = %r{\Aaws s3 cp s3://sre-signoz-geoip-327006267595-ap-southeast-1/geoip/#{mmdb_name} /geoip/(#{mmdb_name})\z}
# 掛載路徑正規化（//conf、/conf/./ 等都等於 /conf）
norm = ->(x) { Pathname.new(x.to_s.squeeze("/")).cleanpath.to_s }
under = ->(x, dir) { n = norm.(x); n == dir || n.start_with?("#{dir}/") }
want_labels = { "app" => "otel-gateway", "project" => "sre-signoz-clickhouse", "workload" => "signoz", "geoip-access" => "reader", "kafka-access" => "enabled" }
want_ns = { "project" => "sre-signoz-clickhouse", "workload" => "signoz" }
# 處理器順序是設計的一部分（允許名單、未來時間戳先擋；先刪 client 自帶的 client.address／geo 再由 CDN header 與 GeoIP 填）
geo_chain = %w[memory_limiter filter/allowlist filter/drop-future attributes/extract-ip attributes/drop-client-geo geoip attributes/cleanup-geo batch]
want_proc = { "traces" => geo_chain, "logs" => geo_chain, "metrics" => %w[memory_limiter filter/allowlist filter/drop-future batch] }
# 防偽造：只信任 CDN 自己蓋的 header；先刪 client 自帶的 client.address
want_extract = [{ "key" => "client.address", "action" => "delete" }] +
  %w[by-connecting-ip cf-connecting-ip].map { |h| { "key" => "client.address", "from_context" => h, "action" => "insert" } }
tol = "UnixNano(Now()) + 3600000000000"
want_future = { "traces" => { "span" => ["start_time_unix_nano > #{tol}", "end_time_unix_nano > #{tol}"] },
                "logs" => { "log_record" => ["time_unix_nano > #{tol}"] }, "metrics" => { "datapoint" => ["time_unix_nano > #{tol}"] } }
allow_re = 'not IsMatch(resource.attributes["service.name"], '

objs = docs.map { |d| "#{d["kind"]}/#{d["metadata"]["name"]}" }
allowed = ["ConfigMap/otel-gateway-config", "Deployment/otel-gateway", "Service/otel-gateway", "Service/otel-gateway-internal", "Ingress/otel-gateway"]
(objs - allowed).then { |x| bad << "render 出預期外的物件（SA 要用 SRE 建的 #{ARGV[2]}，chart 不能建）：#{x.join(",")}" unless x.empty? }
bad << "render 有重複的物件：#{objs.join(",")}" unless objs.uniq.size == objs.size

cm = docs.find { |d| d["kind"] == "ConfigMap" && d["metadata"]["name"] == "otel-gateway-config" }
dep = docs.find { |d| d["kind"] == "Deployment" && d["metadata"]["name"] == "otel-gateway" }
bad << "沒有 ConfigMap otel-gateway-config" unless cm
bad << "沒有 Deployment otel-gateway" unless dep
bad << "ConfigMap 應只有 config.yaml 一個 key：#{(cm["data"] || {}).keys.inspect}" if cm && (cm["data"] || {}).keys != ["config.yaml"]

c = (YAML.load(cm["data"]["config.yaml"].to_s) if cm) || {}
db_path = c.dig("processors", "geoip", "providers", "maxmind", "database_path")
if cm
  bad << "receiver 應只有 otlp：#{(c["receivers"] || {}).keys.inspect}" unless (c["receivers"] || {}).keys == ["otlp"]
  ex = c["exporters"] || {}
  bad << "exporter 應剛好是 kafka/traces、kafka/logs、kafka/metrics：#{ex.keys.sort.inspect}" unless ex.keys.sort == sigs.map { |s| "kafka/#{s}" }.sort
  sigs.each do |s|
    e = ex["kafka/#{s}"]
    (bad << "kafka/#{s} 不是設定物件"; next) unless e.is_a?(Hash)
    bad << "kafka/#{s} 的 brokers 不是 #{brokers.inspect}：#{e["brokers"].inspect}" unless e["brokers"] == brokers
    bad << "kafka/#{s} 的 topic 不是 signoz-#{s}-v1：#{e.dig(s, "topic").inspect}" unless e.dig(s, "topic") == "signoz-#{s}-v1"
    bad << "kafka/#{s} 的 encoding 不是 otlp_proto" unless e.dig(s, "encoding") == "otlp_proto"
  end
  pl = c.dig("service", "pipelines") || {}
  bad << "pipeline 應剛好是 traces、logs、metrics：#{pl.keys.sort.inspect}" unless pl.keys.sort == sigs.sort
  sigs.each do |s|
    p = pl[s]
    (bad << "#{s} pipeline 不是有效的設定物件：#{p.inspect}"; next) unless p.is_a?(Hash)
    bad << "#{s} pipeline 的 receivers 應只有 otlp：#{p["receivers"].inspect}" unless p["receivers"] == ["otlp"]
    bad << "#{s} pipeline 的 exporters 應只有 kafka/#{s}：#{p["exporters"].inspect}" unless p["exporters"] == ["kafka/#{s}"]
    bad << "#{s} pipeline 的 processors 順序不對：#{p["processors"].inspect}" unless p["processors"] == want_proc[s]
  end
  pr = c["processors"] || {}
  bad << "attributes/extract-ip 不是「先刪 client.address、只從 CDN header 取」：#{pr.dig("attributes/extract-ip", "actions").inspect}" unless pr.dig("attributes/extract-ip", "actions") == want_extract
  fut = pr["filter/drop-future"] || {}
  want_future.each { |s, w| bad << "filter/drop-future 的 #{s} 條件不是 +1 小時：#{fut[s].inspect}" unless fut[s] == w }
  al = pr["filter/allowlist"] || {}
  { "traces" => "span", "logs" => "log_record", "metrics" => "metric" }.each do |s, k|
    v = al.dig(s, k)
    bad << "filter/allowlist 的 #{s} 不是 service.name 允許名單：#{v.inspect}" unless v.is_a?(Array) && v.size == 1 && v[0].to_s.start_with?(allow_re)
  end
  bad << "geoip 的 mmdb 路徑應為 /geoip/<檔名>.mmdb：#{db_path.inspect}" unless db_path.to_s =~ %r{\A/geoip/#{mmdb_name}\z}
end

if dep && cm
  t = dep["spec"]["template"]; ps = t["spec"]; l = t["metadata"]["labels"] || {}
  bad << "serviceAccountName 不是 #{ARGV[2]}：#{ps["serviceAccountName"].inspect}" unless ps["serviceAccountName"] == ARGV[2]
  want_labels.each { |k, v| bad << "pod label #{k}=#{v} 缺少或不對：#{l[k].inspect}" unless l[k] == v }
  bad << "Deployment selector 應為 app=otel-gateway：#{dep.dig("spec", "selector", "matchLabels").inspect}" unless dep.dig("spec", "selector", "matchLabels") == { "app" => "otel-gateway" }
  bad << "nodeSelector 不符 SRE 規則：#{ps["nodeSelector"].inspect}" unless ps["nodeSelector"] == want_ns
  # 不寫 effect＝NoSchedule、NoExecute 都容忍（m6a 兩種 taint 都有）；operator 沒寫時預設 Equal
  #   整份 tolerations 只能有這一條（多一條無 key 的 Exists 就等於容忍所有 taint）
  tl = ps["tolerations"].to_a
  bad << "tolerations 應只有一條 dedicated=signoz、operator Equal、不寫 effect：#{tl.inspect}" unless tl.size == 1 && tl[0]["key"] == "dedicated" && tl[0]["value"] == "signoz" && [nil, "Equal"].include?(tl[0]["operator"]) && tl[0]["effect"].nil?
  init = ps["initContainers"].to_a.find { |x| x["name"] == "download-geoip" }
  cmd = init && init["command"]
  m = cmd.is_a?(Array) && cmd.size == 3 && cmd[0, 2] == ["sh", "-c"] && geo_src.match(cmd[2])
  bad << "download-geoip 應從新 bucket 的 geoip/ 下載到 #{db_path}：#{cmd.inspect}" unless m && "/geoip/#{m[1]}" == db_path
  col = ps["containers"].to_a.find { |x| x["name"] == "collector" }
  if col.nil? then bad << "沒有 collector container"
  else
    bad << "collector args 應只有 --config=/conf/config.yaml：#{col["args"].inspect}" unless col["args"] == ["--config=/conf/config.yaml"]
    bad << "collector 不能另設 command：#{col["command"].inspect}" if col["command"]
    mnt = col["volumeMounts"].to_a.find { |x| x["mountPath"] == "/conf" }
    vol = mnt && ps["volumes"].to_a.find { |v| v["name"] == mnt["name"] }
    # 要整個 ConfigMap 原樣投影（不能用 items／subPath 把別的 key 換成 config.yaml）
    ok = vol && vol.dig("configMap", "name") == "otel-gateway-config" && vol["configMap"]["items"].nil? && mnt["subPath"].nil? && mnt["subPathExpr"].nil?
    bad << "/conf 應原樣掛 ConfigMap otel-gateway-config（不能有 items／subPath）：#{vol.inspect} #{mnt.inspect}" unless ok
    shadow = col["volumeMounts"].to_a.reject { |x| x.equal?(mnt) }.select { |x| under.(x["mountPath"], "/conf") }
    bad << "有其他掛載會蓋掉 /conf：#{shadow.map { |x| x["mountPath"] }.join(",")}" unless shadow.empty?
    # /geoip：兩個容器都只能有一個掛載落在 /geoip（含底下），且是同一個 volume 的根目錄
    gms = col["volumeMounts"].to_a.select { |x| under.(x["mountPath"], "/geoip") }
    ims = init ? init["volumeMounts"].to_a.select { |x| under.(x["mountPath"], "/geoip") } : []
    gm, im = gms[0], ims[0]
    same = gms.size == 1 && ims.size == 1 && gm["mountPath"] == "/geoip" && im["mountPath"] == "/geoip" && gm["name"] == im["name"] &&
           [gm, im].all? { |x| x["subPath"].nil? && x["subPathExpr"].nil? }
    bad << "init container 與 collector 看到的 /geoip 不是同一個 volume 的同一層：#{ims.inspect} #{gms.inspect}" unless same
  end
end

svc = docs.find { |d| d["kind"] == "Service" && d["metadata"]["name"] == "otel-gateway" }
bad << "Service otel-gateway 應為 ClusterIP：#{svc && svc["spec"]["type"].inspect}" unless svc && svc["spec"]["type"] == "ClusterIP"
if (nlb = docs.find { |d| d["kind"] == "Service" && d["metadata"]["name"] == "otel-gateway-internal" })
  a = nlb["metadata"]["annotations"] || {}
  bad << "NLB 缺 internal 註記（會建成公網 NLB）" unless a["service.beta.kubernetes.io/aws-load-balancer-internal"] == "true" && a["service.beta.kubernetes.io/aws-load-balancer-scheme"] == "internal"
  sr = nlb["spec"]["loadBalancerSourceRanges"].to_a
  bad << "NLB 的 sourceRanges 不能空" if sr.empty?
  ranges = { 4 => [], 6 => [] }
  sr.each do |r|
    ip = (IPAddr.new(r) if r.is_a?(String) && r == r.strip && r.include?("/")) rescue nil
    (bad << "NLB 的 sourceRanges 有無效的網段：#{r.inspect}"; next) if ip.nil?
    ranges[ip.ipv4? ? 4 : 6] << [ip.to_range.first.to_i, ip.to_range.last.to_i]
  end
  # 合併後若涵蓋整個位址空間（例如 0.0.0.0/1＋128.0.0.0/1）也算全開
  { 4 => 32, 6 => 128 }.each do |fam, bits|
    cur = nil
    ranges[fam].sort.each { |a, b| cur = cur.nil? ? [a, b] : (a <= cur[1] + 1 ? [cur[0], [cur[1], b].max] : (break)) }
    bad << "NLB 的 sourceRanges 合起來等於 IPv#{fam} 全開" if cur && cur[0].zero? && cur[1] == 2**bits - 1
  end
end

# Ingress：只能走 SRE 的 haproxy、每條規則都有明確 host、只轉 OTLP HTTP 三個路徑到 otel-gateway:4318
ing = docs.find { |d| d["kind"] == "Ingress" && d["metadata"]["name"] == "otel-gateway" }
ing_hosts = []
if ing
  sp = ing["spec"] || {}
  bad << "Ingress 的 ingressClassName 應為 haproxy（SRE 的 haproxy-ingress）：#{sp["ingressClassName"].inspect}" unless sp["ingressClassName"] == "haproxy"
  bad << "Ingress 不能有 defaultBackend（會吃掉沒對到 host 的流量）" if sp["defaultBackend"]
  hook = (ing.dig("metadata", "annotations") || {}).keys.grep(%r{\Ahelm\.sh/})
  bad << "Ingress 不能帶 helm.sh/ 註記（#{hook.join(",")}：hook 不會隨 release 部署）" unless hook.empty?
  bad << "Ingress 不設 tls（TLS 由 SRE 的 HAProxy 處理）：#{sp["tls"].inspect}" if sp["tls"]
  want_paths = %w[/v1/traces /v1/logs /v1/metrics]
  rules = sp["rules"].to_a
  bad << "Ingress 沒有任何規則" if rules.empty?
  rules.each do |r|
    h = r["host"].to_s
    bad << "Ingress 的 host 要是完整的 DNS 名稱（不能空、不能有萬用字元）：#{r["host"].inspect}" unless h =~ /\A(?=.{1,253}\z)([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,}\z/
    ing_hosts << h
    ps = r.dig("http", "paths").to_a
    got = ps.map { |x| [x["path"], x["pathType"], x.dig("backend", "service", "name"), x.dig("backend", "service", "port", "number")] }.sort
    bad << "Ingress #{h} 的路徑應剛好是 #{want_paths.join("、")}（Exact）→ otel-gateway:4318：#{got.inspect}" unless got == want_paths.map { |x| [x, "Exact", "otel-gateway", 4318] }.sort
  end
  bad << "Ingress 有重複的 host：#{ing_hosts.inspect}" unless ing_hosts.uniq.size == ing_hosts.size
end
bad << "沒有任何對外入口（NLB 與 Ingress 都沒開）" unless nlb || ing

File.write(ARGV[1], objs.join("\n") + "\n")
File.write(ARGV[1] + ".hosts", ing_hosts.join("\n") + (ing_hosts.empty? ? "" : "\n"))
if bad.empty?
  entry = [nlb && "internal NLB", ing && "Ingress（haproxy，#{ing_hosts.join("、")}）"].compact.join("＋")
  puts "  ✅ 只送新 Kafka 的 3 個 topic、允許名單／未來時間戳／防偽造／GeoIP 處理鏈完整、用 SRE 的 SA #{ARGV[2]}、pod 符合 SRE 規則、入口：#{entry}"
else
  bad.each { |b| puts "  ❌ #{b}" }; exit 1
end
RUBY
cat > "$TMP/cmdata.rb" <<'RUBY'
# encoding: utf-8
# cmdata.rb render|live <檔>：ConfigMap otel-gateway-config 的全部 data＋binaryData 轉成可比對的文字（排序後的 JSON，保留結尾換行）
#   render＝helm template／helm get manifest 的多文件輸出（沒有這個 ConfigMap 時輸出空）；live＝kubectl get -o yaml
require "yaml"; require "json"
mode, file = ARGV
txt = File.read(file, encoding: "UTF-8")
d = case mode
    when "render" then YAML.load_stream(txt).compact.find { |x| x["kind"] == "ConfigMap" && x["metadata"]["name"] == "otel-gateway-config" } || {}
    when "live" then YAML.load(txt) or abort "讀不到線上 ConfigMap"
    else abort "mode 要是 render 或 live" end
%w[data binaryData].each { |f| (d[f] || {}).sort.each { |k, v| puts JSON.generate([f, k, v]) } }
RUBY
# relmanifest.rb <上一版 manifest> <這次 render>：列出 helm 這次會新增／刪除／修改的物件（修改的附 diff）；有刪除時 exit 3
cat > "$TMP/relmanifest.rb" <<'RUBY'
# encoding: utf-8
require "yaml"; require "tempfile"
load = ->(f) { YAML.load_stream(File.read(f, encoding: "UTF-8")).compact.to_h { |d| ["#{d["kind"]}/#{d["metadata"]["name"]}", d] } }
old, new = load.(ARGV[0]), load.(ARGV[1])
(new.keys - old.keys).each { |k| puts "    + 新增 #{k}" }
(old.keys - new.keys).each { |k| puts "    ⚠️  刪除 #{k}" }
(old.keys & new.keys).each do |k|
  a, b = YAML.dump(old[k]), YAML.dump(new[k])
  next if a == b
  puts "    ~ 修改 #{k}："
  fa = Tempfile.new("a"); fb = Tempfile.new("b"); fa.write(a); fb.write(b); fa.close; fb.close
  out = `diff -u #{fa.path} #{fb.path}`
  abort "diff 失敗" unless [0, 1].include?($?.exitstatus)
  puts out.lines.drop(2).map { |l| "      #{l}" }.join
end
puts "    （上一版 release 與這次 render 相同）" if old == new
exit((old.keys - new.keys).empty? ? 0 : 3)
RUBY

echo "=== 1. render（${CHART_DIR} $(basename "$CHART" .tgz | sed 's/otel-gateway-//')、${VALUES}）與設定檢查"
helm template "$RELEASE" "$CHART" -n "$NS" -f "$V" > "$TMP/render.yaml" || die "helm template 失敗"
ruby "$TMP/check.rb" "$TMP/render.yaml" "$TMP/objs.txt" "$SA" || die "設定檢查沒過，不部署"
ruby "$TMP/cmdata.rb" render "$TMP/render.yaml" > "$TMP/cm.new" || die "取 render 的 ConfigMap 失敗"
[[ $SMOKE_VIA != ingress || -s $TMP/objs.txt.hosts ]] || die "SMOKE_VIA=ingress 但這份 values 沒有開 Ingress"
[[ ${RENDER_ONLY:-} == yes ]] && { echo "（RENDER_ONLY：不連 cluster）"; exit 0; }

# kget <輸出檔> <kubectl get 參數…>：0＝取得、1＝NotFound；其他錯誤直接中止並顯示原因
kget() {
  local out=$1; shift
  if "${K[@]}" get "$@" > "$out" 2> "$TMP/kget.err"; then return 0; fi
  grep -q '(NotFound)' "$TMP/kget.err" && return 1
  cat "$TMP/kget.err" >&2; die "kubectl get $* 失敗（不是 NotFound，見上）"
}

smoke() {  # 經 port-forward 送一筆帶 CDN header 的 span（trace id 唯一），到 ClickHouse 確認落地、GeoIP 查出 US
  # 呼叫端是 `smoke || …`，函式內 set -e 不生效：每一步都要自己檢查
  local port=${SMOKE_PORT:-34318} tid now code got="" i ready=0
  tid=$(ruby -rsecurerandom -e 'puts SecureRandom.hex(16)') && [[ $tid =~ ^[0-9a-f]{32}$ ]] || { echo "  ❌ 產生 trace id 失敗"; return 1; }
  now=$(ruby -e 'puts (Time.now.to_f * 1e9).to_i') && [[ $now =~ ^[0-9]{19}$ ]] || { echo "  ❌ 取時間失敗"; return 1; }
  ruby -rjson -rsecurerandom -e 'puts JSON.generate(resourceSpans: [{ resource: { attributes: [{ key: "service.name", value: { stringValue: "official-web" } }] },
    scopeSpans: [{ scope: { name: "gw-deploy-smoke" }, spans: [{ traceId: ARGV[0], spanId: SecureRandom.hex(8), name: "gw-deploy-smoke", kind: 1,
      startTimeUnixNano: ARGV[1], endTimeUnixNano: (ARGV[1].to_i + 1_000_000).to_s, attributes: [{ key: "deploy.smoke", value: { boolValue: true } }] }] }] }])' \
    "$tid" "$now" > "$TMP/smoke.json" || { echo "  ❌ 產生 span 失敗"; return 1; }
  local -a hosthdr=() curlx=()
  local url="http://127.0.0.1:${port}/v1/traces"
  if [[ $SMOKE_VIA == url ]]; then
    url="${SMOKE_URL%/}/v1/traces"
    if [[ -n ${SMOKE_RESOLVE:-} ]]; then
      local hp; hp=$(ruby -ruri -e 'u = URI(ARGV[0]); puts "#{u.host}:#{u.port}"' "$SMOKE_URL") || { echo "  ❌ 解析 SMOKE_URL 失敗"; return 1; }
      curlx+=(--resolve "${hp}:${SMOKE_RESOLVE}" --noproxy '*')   # 走 proxy 時 --resolve 不作用，會打到 DNS 指的地方
    fi
    [[ ${SMOKE_INSECURE:-} != yes ]] || curlx+=(-k)
    echo "=== SMOKE：直接 POST ${url}${SMOKE_RESOLVE:+（連到 ${SMOKE_RESOLVE}）}${curlx[*]:+ ${curlx[*]}}，送 trace ${tid}（驗證這個入口接到新 cluster）"
  elif [[ $SMOKE_VIA == ingress ]]; then
    # 測的是線上的路由：host 取線上 Ingress 的（本機 values 可能改了還沒部署）
    local host; host=$("${K[@]}" -n "$NS" get ingress otel-gateway -o jsonpath='{.spec.rules[0].host}' 2> "$TMP/ing.err") \
      || { echo "  ❌ 讀不到線上的 Ingress otel-gateway：$(head -c 200 "$TMP/ing.err")"; return 1; }
    [[ -n $host ]] || { echo "  ❌ 線上 Ingress otel-gateway 沒有 host"; return 1; }
    grep -qxF "$host" "$TMP/objs.txt.hosts" || echo "  ⚠️  線上 Ingress 的 host（${host}）不在這份 values 裡：測的是線上的設定"
    hosthdr=(-H "Host: ${host}")
    echo "=== SMOKE：port-forward ${HAPROXY_NS}/svc/${HAPROXY_SVC}:80 → 127.0.0.1:${port}，Host ${host}，送 trace ${tid}（驗證 haproxy → gateway）"
    "${K[@]}" -n "$HAPROXY_NS" port-forward --address 127.0.0.1 "svc/${HAPROXY_SVC}" "${port}:80" > "$TMP/pf.log" 2>&1 &
  else
    echo "=== SMOKE：port-forward svc/otel-gateway → 127.0.0.1:${port}，送 trace ${tid}"
    "${K[@]}" -n "$NS" port-forward --address 127.0.0.1 svc/otel-gateway "${port}:4318" > "$TMP/pf.log" 2>&1 &
  fi
  if [[ $SMOKE_VIA != url ]]; then
  PF_PID=$!
  for i in $(seq 1 30); do
    grep -q "Forwarding from 127.0.0.1:${port} " "$TMP/pf.log" 2>/dev/null && { ready=1; break; }
    kill -0 "$PF_PID" 2>/dev/null || break
    sleep 0.5
  done
  if ((ready == 0)); then
    echo "  ❌ port-forward 沒有在 15 秒內綁好 127.0.0.1:${port}（port 被占用？沒有 port-forward 權限？見後面的訊息）：$(tr '\n' ' ' < "$TMP/pf.log" | head -c 300)"
    kill "$PF_PID" 2>/dev/null || true; wait "$PF_PID" 2>/dev/null || true; PF_PID=""; return 1
  fi
  fi
  code=$(curl -q -sS -m 10 -o "$TMP/smoke.out" -w '%{http_code}' -X POST ${hosthdr[@]+"${hosthdr[@]}"} ${curlx[@]+"${curlx[@]}"} -H 'Content-Type: application/json' -H 'by-connecting-ip: 8.8.8.8' \
    --data-binary @"$TMP/smoke.json" "$url" 2> "$TMP/curl.err") || code="curl 失敗（結束碼 $?：$(tr '\n' ' ' < "$TMP/curl.err" | head -c 150)）"
  if [[ -n $PF_PID ]]; then kill "$PF_PID" 2>/dev/null || true; wait "$PF_PID" 2>/dev/null || true; PF_PID=""; fi
  if [[ $code != 200 ]]; then
    echo "  ❌ 回 ${code}：$(head -c 200 "$TMP/smoke.out" 2>/dev/null)"
    [[ $SMOKE_VIA != ingress ]] || echo "     （經 haproxy：404＝Ingress 規則／Host 沒對上；502／503／504 或 curl 逾時（結束碼 28）＝haproxy 連不到 gateway，多半是 NetworkPolicy 沒放行 ${HAPROXY_NS} → app=otel-gateway 4318）"
    return 1
  fi
  echo "  gateway 回 200，等 ClickHouse 落地（最多 90 秒）"
  # 用 trace id 找自己這筆；限定最近時間（ts_bucket_start 是主鍵首欄），不掃歷史／冷層；單次查詢最多 10 秒
  local q="SELECT count(), any(attributes_string['geo.country_iso_code']), any(attributes_string['client.address']) FROM signoz_traces.signoz_index_v3 WHERE ts_bucket_start >= toUnixTimestamp(now() - INTERVAL 2 HOUR) AND timestamp >= now() - INTERVAL 1 HOUR AND trace_id = '${tid}' SETTINGS max_execution_time = 10"
  local deadline=$((SECONDS + 90))
  while ((SECONDS < deadline)); do
    got=$("${K[@]}" --request-timeout=30s -n "$CH_NS" exec "$CH_POD" -c clickhouse -- clickhouse-client -q "$q" < /dev/null 2> "$TMP/smoke.err") \
      || { echo "  ❌ 查 ClickHouse 失敗：$(tr '\n' ' ' < "$TMP/smoke.err" | head -c 300)"; return 1; }
    [[ ${got%%$'\t'*} != 0 ]] && break
    sleep 3
  done
  [[ ${got%%$'\t'*} == 1 ]] || { echo "  ❌ 90 秒內 span 沒有進新 cluster 的 ClickHouse（筆數「${got%%$'\t'*}」）$([[ $SMOKE_VIA == url ]] && echo "：回了 200 卻沒落地，最可能是這個入口接到的不是新 cluster（例如舊環境）；否則是 gateway → Kafka → collector 哪段斷了" || echo "；gateway → Kafka → collector 哪段斷了：看 gateway／collector log、kafka-ui lag")"; return 1; }
  local geo addr; geo=$(cut -f2 <<< "$got"); addr=$(cut -f3 <<< "$got")   # 不用 read：tab 是 IFS 空白，空欄會被吃掉、後面的欄位往前移
  [[ $addr == 8.8.8.8 ]] || { echo "  ❌ span 進來了，但 client.address＝「${addr}」，應為送出的 by-connecting-ip 8.8.8.8（header 沒被取用$([[ $SMOKE_VIA == ingress ]] && echo "，或被 haproxy 拿掉／改寫")$([[ $SMOKE_VIA == url ]] && echo "，或被這個入口／CDN 拿掉、改寫成真實來源 IP——經 CDN 時被改寫是正確的防偽造行為，代表這條路本身是通的")）"; return 1; }
  [[ $geo == US ]] || { echo "  ❌ client.address 正確，但 geo.country_iso_code＝「${geo}」（應為 US：mmdb 沒載到或查不到）"; return 1; }
  echo "  ✅ span 經$([[ $SMOKE_VIA == ingress ]] && echo " haproxy →")$([[ $SMOKE_VIA == url ]] && echo " ${SMOKE_URL} →") gateway → Kafka → collector 進到 ClickHouse，client.address＝8.8.8.8（header 原樣），GeoIP 查出 US"
}

# release 狀態（用 helm history：helm 3／4 都能用；helm 4 的 list 已沒有 --all）
#   輸出「最新 revision、最新狀態、helm upgrade 會拿來比的基準 revision、最後成功的 revision」；release 不存在時輸出空
rel_state() {
  if "${H[@]}" -n "$NS" history "$RELEASE" -o json > "$TMP/hist.json" 2> "$TMP/hist.err"; then
    ruby -rjson -e 'h = JSON.parse(File.read(ARGV[0])).sort_by { |r| r["revision"].to_i }; l = h.last
      ok = h.select { |r| %w[deployed superseded].include?(r["status"]) }.map { |r| r["revision"].to_i }.max
      # 與 helm upgrade 相同：最新的是 deployed 就用它；否則用 deployed 那一版；都沒有且最新是 failed／superseded 才用最新的
      base = (h.reverse.find { |r| r["status"] == "deployed" } || (%w[failed superseded].include?(l["status"]) ? l : nil))
      puts [l["revision"], l["status"], base ? base["revision"] : "-", ok || "-", l["chart"], l["updated"].to_s.delete(" ")].join(" ")' "$TMP/hist.json" || die "解析 helm history 失敗"
  elif grep -q 'release: not found' "$TMP/hist.err"; then :
  else cat "$TMP/hist.err" >&2; die "helm history 失敗（見上）"; fi
}

echo "=== 2. cluster 前置條件（唯讀）"
pre=0
if kget "$TMP/sa.json" -n "$NS" serviceaccount "$SA" -o json; then
  role=$(ruby -rjson -e 'puts JSON.parse(File.read(ARGV[0])).dig("metadata", "annotations", "eks.amazonaws.com/role-arn").to_s' "$TMP/sa.json")
  [[ -n $role ]] && echo "  ✅ ServiceAccount ${NS}/${SA}（IRSA ${role##*/}）" || { echo "  ❌ ${NS}/${SA} 沒有 eks.amazonaws.com/role-arn（下載 mmdb 會沒有權限）"; pre=1; }
else echo "  ❌ 沒有 ServiceAccount ${NS}/${SA}（SRE 建的）"; pre=1; fi
((pre == 0)) || die "前置條件不齊"
echo "  （mmdb 是否已放在 geoip bucket、Kafka 是否連得到，本腳本看不到：部署後 init container／SMOKE 會驗證）"

echo "=== 3. 差異"
state=$(rel_state)
cm_drift=0 deletes=0
if [[ -z $state ]]; then
  echo "  （release ${RELEASE} 還不存在：這次是全新安裝，會建立：）"
  sed 's/^/    /' "$TMP/objs.txt"
  # 名稱衝突：render 的每個物件都不能已經存在（不屬於這個 release 的，helm install 會失敗）
  while IFS= read -r o; do
    [[ -n $o ]] || continue
    kind=$(tr '[:upper:]' '[:lower:]' <<< "${o%%/*}")
    kget /dev/null -n "$NS" "${kind}/${o#*/}" -o name < /dev/null && die "${NS}/${o} 已存在但不屬於 helm release ${RELEASE}（誰建的？先確認再處理）"
  done < "$TMP/objs.txt"
  rollback="首次安裝失敗：看 pods 狀態，必要時 helm --kube-context \"${KCTX}\" -n ${NS} uninstall ${RELEASE}"
else
  read -r cur_rev cur_status base_rev good_rev cur_chart _ <<< "$state"
  echo "  目前 release：revision ${cur_rev}（${cur_chart}，${cur_status}）"
  case $cur_status in
    deployed|failed|superseded) ;;
    pending-*|uninstalling) die "release 狀態是 ${cur_status}：有其他 helm 操作進行中或卡住，先確認再處理";;
    *) die "release 狀態是 ${cur_status}（例如 uninstall --keep-history 留下的歷史）：這種狀態本腳本不處理，先確認再處理";;
  esac
  [[ $base_rev != - ]] || die "找不到 helm upgrade 會用的基準 revision（沒有 deployed 版本），先確認再處理"
  if [[ $good_rev != - ]]; then rollback="退回最後成功的版本：helm --kube-context \"${KCTX}\" -n ${NS} rollback ${RELEASE} ${good_rev}"
  else rollback="這個 release 還沒有成功部署過：看 pods 狀態，必要時 helm --kube-context \"${KCTX}\" -n ${NS} uninstall ${RELEASE}"; fi
  # 3a. helm 會做的變更：基準 revision 的 manifest → 這次 render（看得到 kubectl diff 看不到的「刪除」，例如關掉 NLB）
  "${H[@]}" -n "$NS" get manifest "$RELEASE" --revision "$base_rev" > "$TMP/prev.yaml" || die "helm get manifest 失敗"
  echo "  3a. helm 會做的變更（基準 revision ${base_rev} → 這次 render）："
  rc=0; ruby "$TMP/relmanifest.rb" "$TMP/prev.yaml" "$TMP/render.yaml" || rc=$?
  case $rc in 0) ;; 3) deletes=1; echo "  ⚠️  這次會刪除上面標示的物件（NLB 被刪＝外部入口中斷）。確定要刪，部署時加 ALLOW_DELETE=yes";; *) die "比對 release manifest 失敗";; esac
  # 3b. 線上漂移：線上 ConfigMap 與基準 revision 不同＝有人手改過（helm 的 checksum 由 render 算，不會因此重啟 pod）
  ruby "$TMP/cmdata.rb" render "$TMP/prev.yaml" > "$TMP/cm.prev" || die "解析基準 revision 的 ConfigMap 失敗"
  if kget "$TMP/live-cm.yaml" -n "$NS" configmap otel-gateway-config -o yaml; then ruby "$TMP/cmdata.rb" live "$TMP/live-cm.yaml" > "$TMP/cm.live" || die "解析線上 ConfigMap 失敗"
  else echo "  ⚠️  線上沒有 ConfigMap otel-gateway-config"; : > "$TMP/cm.live"; fi
  rc=0; diff -u "$TMP/cm.prev" "$TMP/cm.live" > "$TMP/cm.drift" || rc=$?
  case $rc in
    0) echo "  3b. ✅ 線上 gateway ConfigMap 與基準 revision 相同（沒有被手改）";;
    1) echo "  3b. ⚠️  線上 gateway ConfigMap 被手改過（與基準 revision 不同）；部署後會重啟 gateway 確保載入正確設定："; sed 's/^/      /' "$TMP/cm.drift"; cm_drift=1;;
    *) die "比對線上 ConfigMap 失敗（diff 結束碼 ${rc}）";;
  esac
  # 3c. 其他物件的線上狀態 vs 這次 render（看 SRE 手改的 nodeSelector／toleration 等；可能帶 last-applied 註記之類的雜訊）
  ruby -ryaml -e 'docs = YAML.load_stream(File.read(ARGV[0])).compact.reject { |d| d["kind"] == "ConfigMap" && d["metadata"]["name"] == "otel-gateway-config" }
    File.write(ARGV[1], docs.map { |d| YAML.dump(d) }.join)' "$TMP/render.yaml" "$TMP/rest.yaml" || die "整理 render 失敗"
  rc=0; "${K[@]}" -n "$NS" diff -f "$TMP/rest.yaml" > "$TMP/rest.diff" 2>&1 || rc=$?
  case $rc in
    0) echo "  3c. ✅ 其他物件的線上狀態與 render 相同";;
    1) echo "  3c. 其他物件的線上狀態 vs render（kubectl diff）："; sed 's/^/      /' "$TMP/rest.diff";;
    *) cat "$TMP/rest.diff"; die "kubectl diff 失敗（結束碼 ${rc}）";;
  esac
fi

if [[ ${CONFIRM:-} != yes ]]; then
  if [[ ${SMOKE:-} == yes ]]; then
    [[ -n $state ]] || die "release 還不存在，沒東西可以 SMOKE"
    smoke || die "SMOKE 沒過"
    exit 0
  fi
  echo; echo "（沒有 CONFIRM=yes：只檢查、不部署。確認差異沒問題後加 CONFIRM=yes 重跑）"; exit 0
fi
((deletes == 0)) || [[ ${ALLOW_DELETE:-} == yes ]] || die "這次會刪除物件（見 3a），要部署請加 ALLOW_DELETE=yes"
# 上面的差異是對檢查當下的 release 算的：這中間若有別人部署過，差異（尤其刪除）就不準了
state_now=$(rel_state)   # 獨立一行：rel_state 失敗（die 在 $() 子 shell 裡）時 set -e 才會中止，不會變成空字串跟「不存在」比對成功
[[ $state_now == "$state" ]] || die "release 在檢查之後被改過（原本：${state:-不存在}）：重跑一次檢查"

echo "=== 4. helm upgrade --install（chart 與 values 用上面檢查過的快照）"
DEPLOY_START=$(ruby -e 'puts Time.now.utc.strftime("%Y-%m-%dT%H:%M:%S.%NZ")') || die "取時間失敗"
hflags=()
if [[ ${FORCE_CONFLICTS:-} == yes ]]; then
  helm version --short 2>/dev/null | grep -q '^v4\.' || die "FORCE_CONFLICTS=yes 只適用 helm 4（helm 3 不用 server-side apply，不會有這種 conflict）"
  hflags+=(--server-side=true --force-conflicts)   # --server-side 預設 auto 沿用上一版的方式；上一版若是 client-side，單給 --force-conflicts 會報錯
  echo "  （FORCE_CONFLICTS：在 helm 之外被改過的欄位，會以這次 render 為準蓋掉）"
fi
if ! "${H[@]}" upgrade --install "$RELEASE" "$CHART" -n "$NS" -f "$V" --wait --timeout 10m ${hflags[@]+"${hflags[@]}"} 2>&1 | tee "$TMP/helm.out"; then
  if grep -q 'conflict occurred while applying' "$TMP/helm.out"; then
    echo "--- 這是 server-side apply 的欄位衝突：有人在 helm 之外（kubectl patch／edit、Rancher）改過上面那個物件的欄位。"
    echo "    衝突的那個物件沒有被改；但 helm 會繼續套用其他物件，所以其他有變更的物件可能已經是新版（例如 ConfigMap 已換、Deployment 卻沒換）。"
    echo "    看過 3b／3c 的差異、確定以 repo 為準，加 FORCE_CONFLICTS=yes 重跑把全部補齊；要放棄這次變更就用下面的 rollback。"
    echo "    ${rollback}"
    die "helm 失敗：欄位衝突（見上）"
  fi
  # pod 常常是根本沒被建出來（admission 擋 ReplicaSet／pod），原因只在 Deployment 的 Conditions／Events
  echo "--- Deployment otel-gateway 的狀態與事件："
  "${K[@]}" -n "$NS" describe deployment otel-gateway < /dev/null 2>&1 | sed -n '/^Replicas:/p;/^Conditions:/,$p' || true
  die "helm 失敗（原因看上面的 Conditions／Events）。${rollback}"
fi

echo "=== 5. 部署後檢查"
post=0
pfail() { echo "  ❌ $*"; post=1; }
pget() {  # pget <輸出檔> <kubectl get 參數…>：成功 0；失敗記下原因回 1（這裡起 cluster 已變更，不用 die）
  "${K[@]}" get "${@:2}" > "$1.tmp" 2> "$TMP/pget.err" && { mv "$1.tmp" "$1"; return 0; }
  pfail "kubectl get ${*:2} 失敗：$(head -c 300 "$TMP/pget.err")"; return 1
}
if ((cm_drift)); then
  if "${K[@]}" -n "$NS" rollout restart deployment/otel-gateway && "${K[@]}" -n "$NS" rollout status deployment/otel-gateway --timeout 10m; then
    echo "  ✅ gateway 已重啟並完成 rollout（部署前線上設定被手改過）"
  else pfail "gateway 重啟／rollout 失敗"; fi
fi
"${K[@]}" -n "$NS" get pods -l app=otel-gateway -o wide || pfail "列 pods 失敗"
if pget "$TMP/live-cm.yaml" -n "$NS" configmap otel-gateway-config -o yaml; then
  if ruby "$TMP/cmdata.rb" live "$TMP/live-cm.yaml" > "$TMP/cm.live"; then
    if diff -q "$TMP/cm.live" "$TMP/cm.new" >/dev/null; then echo "  ✅ 線上 gateway ConfigMap（全部 key）＝這份 values 的 render"
    else pfail "線上 gateway ConfigMap 與 render 不同（有其他東西改了它？）"; diff -u "$TMP/cm.live" "$TMP/cm.new" | sed 's/^/    /' || true; fi
  else pfail "解析線上 ConfigMap 失敗"; fi
fi
if [[ -s $TMP/objs.txt.hosts ]] && pget "$TMP/ing.json" -n "$NS" ingress otel-gateway -o json; then
  ruby -rjson -e 'j = JSON.parse(File.read(ARGV[0])); a = j.dig("status", "loadBalancer", "ingress").to_a.map { |x| x["hostname"] || x["ip"] }.compact
    puts "  ✅ Ingress otel-gateway（#{j["spec"]["ingressClassName"]}）：#{j["spec"]["rules"].map { |r| r["host"] }.join("、")} → ADDRESS #{a.empty? ? "（haproxy 還沒回填，可稍後 kubectl get ingress 看）" : a.join(",")}"' "$TMP/ing.json" \
    || pfail "解析線上 Ingress 失敗"
fi
# SMOKE 先跑，之後再看 log：SMOKE 觸發的 exporter 錯誤／重試警告也要抓到
if [[ ${SMOKE:-} == yes ]]; then smoke || post=1; fi
# collector log 是 console 格式（時間\t等級\t…）。部署開始後的 error／warn 判失敗，之前的只提醒；時間解析不了的算部署後（保守）
#   （沒流量時 log 可能幾乎是空的，不算錯；batch processor 的 deprecation 提示不算）
cat > "$TMP/logcheck.rb" <<'RUBY'
# encoding: utf-8
require "time"
since = Time.iso8601(ARGV[0]); newer = []; older = []
ARGV[1..-1].each do |file|
  File.foreach(file, encoding: "UTF-8") do |l|
    f = l.split("\t", 3)
    next unless f.size >= 2 && %w[error warn].include?(f[1]) && !l.include?("The batch processor is deprecated")
    t = (Time.iso8601(f[0]) rescue nil)
    (t.nil? || t >= since ? newer : older) << l.strip[0, 300]
  end
end
older.last(3).each { |x| puts "OLD\t#{x}" }
newer.last(5).each { |x| puts "NEW\t#{x}" }
puts "COUNT\t#{older.size}\t#{newer.size}"
RUBY
# 只看「正在跑、沒在刪」的 pod：rollout 剛結束時舊 ReplicaSet 的 pod 可能還在 Terminating。collector 重啟過的也要看前一個容器的 log
if pget "$TMP/pods.json" -n "$NS" pods -l app=otel-gateway -o json; then
  ruby -rjson -e 'JSON.parse(File.read(ARGV[0]))["items"].each { |p|
      next unless p["status"]["phase"] == "Running" && !p["metadata"]["deletionTimestamp"]
      c = p["status"]["containerStatuses"].to_a.find { |s| s["name"] == "collector" }
      puts "#{p["metadata"]["name"]} #{c ? c["restartCount"].to_i : 0}" }' "$TMP/pods.json" > "$TMP/pods.txt" \
    || pfail "解析 pod 清單失敗"
  [[ -s $TMP/pods.txt ]] || pfail "找不到執行中的 gateway pod"
  while read -r pod restarts; do
    [[ -n $pod ]] || continue
    if "${K[@]}" -n "$NS" logs "$pod" -c download-geoip > "$TMP/init.$pod" 2> "$TMP/log.err" < /dev/null; then
      grep -q 'download: s3://' "$TMP/init.$pod" && echo "  ✅ ${pod}：mmdb 已從 S3 下載" || pfail "${pod} 的 download-geoip log 沒有下載紀錄：$(head -c 300 "$TMP/init.$pod")"
    else pfail "讀不到 ${pod} 的 download-geoip log：$(head -c 300 "$TMP/log.err")"; fi
    if ! "${K[@]}" -n "$NS" logs "$pod" -c collector > "$TMP/log.$pod" 2> "$TMP/log.err" < /dev/null; then pfail "讀不到 ${pod} 的 collector log：$(head -c 300 "$TMP/log.err")"; continue; fi
    logs=("$TMP/log.$pod")
    if ((restarts > 0)); then
      echo "  ⚠️  ${pod}：collector 重啟過 ${restarts} 次，連前一個容器的 log 一起看"
      if "${K[@]}" -n "$NS" logs "$pod" -c collector --previous > "$TMP/prev.$pod" 2> "$TMP/log.err" < /dev/null; then logs+=("$TMP/prev.$pod")
      else pfail "讀不到 ${pod} 前一個 collector 容器的 log：$(head -c 300 "$TMP/log.err")"; fi
    fi
    if ! ruby "$TMP/logcheck.rb" "$DEPLOY_START" "${logs[@]}" > "$TMP/hits.$pod" 2> "$TMP/rb.err"; then pfail "${pod} 的 log 檢查失敗：$(head -c 200 "$TMP/rb.err")"; continue; fi
    read -r _ n_old n_new < <(grep '^COUNT' "$TMP/hits.$pod")
    ((n_old == 0)) || { echo "  ⚠️  ${pod}：部署前有 ${n_old} 筆 error／warn（最後幾筆）："; grep '^OLD' "$TMP/hits.$pod" | cut -f2- | sed 's/^/      /'; }
    if ((n_new > 0)); then pfail "${pod} 部署後有 ${n_new} 筆 error／warn："; grep '^NEW' "$TMP/hits.$pod" | cut -f2- | sed 's/^/      /'
    else echo "  ✅ ${pod}：部署後 collector 沒有 error／warn"; fi
  done < "$TMP/pods.txt"
fi
((post == 0)) || die "部署後檢查沒過（見上）。${rollback}"
echo "完成。"
