#!/usr/bin/env bash
# 新 cluster（sre-internal-eks）BI Parquet 匯出的唯一部署入口：repo 的 bi-export-chart＋sre-internal-eks/bi-export-values.yaml
# （namespace sre-signoz）。部署前檢查 render、列出差異，確認才動手，部署後核對；一次性工作（probe／partial／finalize）也從這裡跑，
# 確保 Job 用的是檢查過的匯出腳本。不要直接 helm upgrade 或手動 apply。
#
# 用法（KCTX 必填，所有連 cluster 的 kubectl／helm 都帶它）：
#   KCTX=<context> bash scripts/bi-export-deploy.sh                         檢查＋列出差異（唯讀）
#   KCTX=<context> CONFIRM=yes bash scripts/bi-export-deploy.sh             部署（CronJob 暫停與否照 values 的 suspend），之後核對
#   KCTX=<context> RUN=probe bash scripts/bi-export-deploy.sh               跑 probe Job：寫讀 <bucket>/_probe/、列目錄、讀 signoz_index_v3
#   KCTX=<context> RUN=partial DATE=2027-01-05 HOURS=14-23 LABEL=new bash scripts/bi-export-deploy.sh
#                                                                            切換日：只匯這幾個小時（台北），寫 part-new.parquet＋_PARTIAL_new
#   KCTX=<context> RUN=finalize DATE=2027-01-05 LABELS=old,new bash scripts/bi-export-deploy.sh
#                                                                            切換日：_PARTIAL_* 必須剛好是 LABELS 那幾份、小時接上，
#                                                                            核對所有 part 檔列數後寫 _SUCCESS
#     RUN 前會確認線上的匯出腳本（ConfigMap）＝這份 render；可以跟 CONFIRM=yes 一起用（先部署再跑）。
#     partial 可加 SKIP_LAG=yes 跳過 ingest 新鮮度檢查（只有「這個 cluster 已不再進資料」時才用）。
#   RENDER_ONLY=yes bash scripts/bi-export-deploy.sh                       只做本機 render＋設定檢查（不連 cluster，不需 KCTX）
#   VALUES=<檔> 可換 values（測試用，相對路徑以 repo 根目錄為準）
# 需要：helm、kubectl、ruby。
set -euo pipefail
export RUBYOPT="-Ku${RUBYOPT:+ $RUBYOPT}"
cd "$(dirname "$0")/.."
NS=sre-signoz RELEASE=bi-export CHART_DIR=bi-export-chart CHI_CRD=sre-internal-eks/clickhouse.yaml
SECRET=clickhouse-bi-export CRONJOB=bi-traces-export SCRIPT_CM=bi-traces-export-script
die() { echo "!! $*" >&2; exit 1; }
[[ -f ${VALUES:=sre-internal-eks/bi-export-values.yaml} ]] || die "找不到 values：$VALUES"
RUN=${RUN:-}
case $RUN in
  "") ;;
  probe) ;;
  partial)
    [[ ${DATE:-} =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "RUN=partial 要 DATE=YYYY-MM-DD"
    [[ ${HOURS:-} =~ ^[0-9]{2}-[0-9]{2}$ ]] || die "RUN=partial 要 HOURS=HH-HH（台北小時，例如 14-23）"
    [[ ${LABEL:-} =~ ^[a-z0-9]{1,16}$ ]] || die "RUN=partial 要 LABEL=<1–16 個小寫英數字>（新 cluster 用 new）";;
  finalize)
    [[ ${DATE:-} =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "RUN=finalize 要 DATE=YYYY-MM-DD"
    [[ ${LABELS:-} =~ ^[a-z0-9]{1,16}(,[a-z0-9]{1,16})+$ ]] || die "RUN=finalize 要 LABELS＝這一天應有的 partial label，逗號分隔（切換日是 old,new）";;
  *) die "RUN 只能是 probe／partial／finalize";;
esac
[[ -z ${SKIP_LAG:-} || ($RUN == partial && $SKIP_LAG == yes) ]] || die "SKIP_LAG=yes 只能跟 RUN=partial 一起用"
if [[ ${RENDER_ONLY:-} != yes ]]; then
  [[ -n ${KCTX:-} ]] || die "要設 KCTX（新 cluster 的 kube context）"
  K=(kubectl --context "$KCTX"); H=(helm --kube-context "$KCTX")
fi
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
# chart 與 values 快照：render、helm upgrade、一次性 Job 用同一份內容。helm package／template 只在本機執行。
cp "$VALUES" "$TMP/values.yaml"; V=$TMP/values.yaml
helm package "$CHART_DIR" -d "$TMP" > /dev/null || die "helm package ${CHART_DIR} 失敗"
CHART=$(ls "$TMP"/bi-export-*.tgz)

cat > "$TMP/check.rb" <<'RUBY'
# encoding: utf-8
# check.rb <render.yaml> <CHI CRD> all|job：all＝主要 render（ConfigMap＋CronJob）；job＝一次性 Job 的 render
require "yaml"; require "uri"; require "rexml/document"
docs = YAML.load_stream(File.read(ARGV[0], encoding: "UTF-8")).compact
chi = YAML.load_file(ARGV[1])
mode = ARGV[2]
bad = []
want_host = "clickhouse-signoz.sre-clickhouse.svc.cluster.local"
want_s3 = "https://signozformat-data.s3.ap-southeast-1.amazonaws.com/traces"
chi_img = chi.dig("spec", "templates", "podTemplates", 0, "spec", "containers", 0, "image")
# 只算 XML 裡真正生效的 <remote_url_allow_hosts><host>（註解掉的不算）
allow_hosts = chi.dig("spec", "configuration", "files").to_h.values.flat_map do |xml|
  next [] unless xml.to_s.include?("remote_url_allow_hosts")
  REXML::XPath.match(REXML::Document.new(xml), "//remote_url_allow_hosts/host").map { |e| e.text.to_s.strip }
end
want_labels = { "project" => "sre-signoz-clickhouse", "workload" => "signoz" }

objs = docs.map { |d| "#{d["kind"]}/#{d["metadata"]["name"]}" }
if mode == "all"
  want_objs = ["ConfigMap/bi-traces-export-script", "CronJob/bi-traces-export"]
  bad << "render 的物件應剛好是 #{want_objs.join("、")}：#{objs.join(",")}" unless objs.sort == want_objs.sort
  bad << "有物件不在 sre-signoz：#{docs.reject { |d| d["metadata"]["namespace"] == "sre-signoz" }.map { |d| d["metadata"]["name"] }.join(",")}" unless docs.all? { |d| d["metadata"]["namespace"] == "sre-signoz" }
  cm = docs.find { |d| d["kind"] == "ConfigMap" }
  bad << "ConfigMap 應只有 export.sh" unless cm && cm["data"].is_a?(Hash) && cm["data"].keys == ["export.sh"]
end

pods = docs.select { |d| %w[CronJob Job].include?(d["kind"]) }.map do |d|
  t = d["kind"] == "CronJob" ? d.dig("spec", "jobTemplate", "spec", "template") : d.dig("spec", "template")
  [d, t]
end
bad << "render 沒有 CronJob／Job" if pods.empty?
pods.each do |d, t|
  n = "#{d["kind"]}/#{d["metadata"]["name"]}"
  ps = t["spec"]; l = t.dig("metadata", "labels") || {}
  want_labels.each { |k, v| bad << "#{n} 的 pod label #{k}=#{v} 缺少或不對：#{l[k].inspect}" unless l[k] == v }
  bad << "#{n} 的 nodeSelector 不符 SRE 規則：#{ps["nodeSelector"].inspect}" unless ps["nodeSelector"] == want_labels
  tl = ps["tolerations"].to_a
  bad << "#{n} 的 tolerations 應只有一條 dedicated=signoz、operator Equal、不寫 effect：#{tl.inspect}" unless tl.size == 1 && tl[0]["key"] == "dedicated" && tl[0]["value"] == "signoz" && [nil, "Equal"].include?(tl[0]["operator"]) && tl[0]["effect"].nil?
  cs = ps["containers"].to_a
  (bad << "#{n} 應只有一個 container"; next) unless cs.size == 1
  c = cs[0]
  bad << "#{n} 的 image（#{c["image"]}）跟 CHI（#{chi_img}）不同" unless c["image"] == chi_img
  bad << "#{n} 的 command 應為 bash /scripts/export.sh：#{c["command"].inspect}" unless c["command"] == ["bash", "/scripts/export.sh"] && c["args"].nil?
  env = c["env"].to_a.to_h { |e| [e["name"], e] }
  v = ->(k) { env.dig(k, "value") }
  bad << "#{n} 的 CH_HOST 不是 #{want_host}：#{v.("CH_HOST").inspect}" unless v.("CH_HOST") == want_host
  bad << "#{n} 的 CH_PORT 不是 9000" unless v.("CH_PORT") == "9000"
  bad << "#{n} 的 CH_USER 不是 bi_export" unless v.("CH_USER") == "bi_export"
  bad << "#{n} 的 CH_DATABASE 不是 signoz_traces（bi_export 只有 signoz_traces.signoz_index_v3 的權限）：#{v.("CH_DATABASE").inspect}" unless v.("CH_DATABASE") == "signoz_traces"
  sk = env.dig("CLICKHOUSE_PASSWORD", "valueFrom", "secretKeyRef")
  bad << "#{n} 的密碼應取自 Secret clickhouse-bi-export／password：#{sk.inspect}" unless sk == { "name" => "clickhouse-bi-export", "key" => "password" }
  s3 = v.("S3_BASE_URL").to_s
  bad << "#{n} 的 S3_BASE_URL 不是 #{want_s3}：#{s3.inspect}" unless s3 == want_s3
  host = (URI.parse(s3).host rescue nil)
  bad << "#{n} 的 S3 主機 #{host.inspect} 不在 CHI 的 remote_url_allow_hosts（#{allow_hosts.join(",")}）" unless host && allow_hosts.include?(host)
  bad << "#{n} 的 EXPORT_TZ 不是 Asia/Taipei" unless v.("EXPORT_TZ") == "Asia/Taipei"
  m = c["volumeMounts"].to_a.find { |x| x["mountPath"] == "/scripts" }
  vol = m && ps["volumes"].to_a.find { |x| x["name"] == m["name"] }
  bad << "#{n} 的 /scripts 應原樣掛 ConfigMap bi-traces-export-script" unless vol && vol.dig("configMap", "name") == "bi-traces-export-script" && vol["configMap"]["items"].nil? && m["subPath"].nil? && m["subPathExpr"].nil?
  bad << "#{n} 不應指定 serviceAccountName（s3() 在 ClickHouse 裡執行，這個 pod 不碰 AWS）：#{ps["serviceAccountName"]}" if ps["serviceAccountName"]
  if d["kind"] == "CronJob"
    bad << "CronJob schedule 應為 \"0 20 * * *\"（UTC＝台北 04:00）：#{d["spec"]["schedule"].inspect}" unless d["spec"]["schedule"] == "0 20 * * *"
    bad << "CronJob concurrencyPolicy 應為 Forbid" unless d["spec"]["concurrencyPolicy"] == "Forbid"
    bad << "CronJob 不應設 timeZone（schedule 以 UTC 解讀）：#{d["spec"]["timeZone"].inspect}" if d["spec"].key?("timeZone")
    bad << "CronJob 的 suspend 要在 values 明確設 true 或 false：#{d["spec"]["suspend"].inspect}" unless [true, false].include?(d["spec"]["suspend"])
    bad << "CronJob 的 pod 不應帶 MODE（排程只做整天匯出）" if env["MODE"]
    puts "SUSPEND=#{d["spec"]["suspend"]}"
  end
end
if bad.empty?
  puts "  ✅ 連 #{want_host}（bi_export／Secret #{"clickhouse-bi-export"}）、寫 #{want_s3}（在 CHI 名單內）、image 同 CHI、pod 符合 SRE 規則"
else
  bad.each { |b| puts "  ❌ #{b}" }; exit 1
end
RUBY
cat > "$TMP/cmdata.rb" <<'RUBY'
# encoding: utf-8
# cmdata.rb render|live <檔>：匯出腳本 ConfigMap 的 data＋binaryData（排序後的 JSON 行）
require "yaml"; require "json"
mode, file = ARGV
txt = File.read(file, encoding: "UTF-8")
d = case mode
    when "render" then YAML.load_stream(txt).compact.find { |x| x["kind"] == "ConfigMap" && x["metadata"]["name"] == "bi-traces-export-script" } || {}
    when "live" then YAML.load(txt) or abort "讀不到線上 ConfigMap"
    else abort "mode 要是 render 或 live" end
%w[data binaryData].each { |f| (d[f] || {}).sort.each { |k, v| puts JSON.generate([f, k, v]) } }
RUBY
cat > "$TMP/relmanifest.rb" <<'RUBY'
# encoding: utf-8
# relmanifest.rb <上一版 manifest> <這次 render>：列出 helm 這次會新增／刪除／修改的物件（修改的附 diff）；有刪除時 exit 3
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

echo "=== 1. render（${CHART_DIR} $(basename "$CHART" .tgz | sed 's/bi-export-//')、${VALUES}）與設定檢查"
helm template "$RELEASE" "$CHART" -n "$NS" -f "$V" > "$TMP/render.yaml" || die "helm template 失敗"
ruby "$TMP/check.rb" "$TMP/render.yaml" "$CHI_CRD" all > "$TMP/check.out" || { grep -v '^SUSPEND=' "$TMP/check.out"; die "設定檢查沒過，不部署"; }
grep -v '^SUSPEND=' "$TMP/check.out"
want_suspend=$(sed -n 's/^SUSPEND=//p' "$TMP/check.out")
[[ $want_suspend == true ]] && echo "  CronJob：暫停（suspend: true，排程不會跑）" || echo "  CronJob：⚠️  啟用（suspend: false，每天 UTC 20:00＝台北 04:00 匯出前一天）"
ruby "$TMP/cmdata.rb" render "$TMP/render.yaml" > "$TMP/cm.new" || die "取 render 的 ConfigMap 失敗"
if [[ -n $RUN ]]; then
  JOB_ID=$(date +%s)
  sets=(--set-string "oneOff.mode=${RUN}" --set-string "oneOff.id=${JOB_ID}")
  [[ $RUN == probe ]] || sets+=(--set-string "oneOff.date=${DATE}")
  [[ $RUN != partial ]] || sets+=(--set-string "oneOff.hours=${HOURS}" --set-string "oneOff.label=${LABEL}")
  [[ $RUN != finalize ]] || sets+=(--set-string "oneOff.labels=${LABELS//,/\,}")   # --set 的逗號要跳脫
  [[ ${SKIP_LAG:-} != yes ]] || sets+=(--set oneOff.skipIngestLagCheck=true)
  helm template "$RELEASE" "$CHART" -n "$NS" -f "$V" -s templates/oneoff-job.yaml "${sets[@]}" > "$TMP/job.yaml" || die "一次性 Job render 失敗"
  ruby "$TMP/check.rb" "$TMP/job.yaml" "$CHI_CRD" job > "$TMP/check-job.out" || { cat "$TMP/check-job.out"; die "一次性 Job 的設定檢查沒過"; }
  read -r JOB JOB_DEADLINE < <(ruby -ryaml -e 'j = YAML.load_stream(File.read(ARGV[0])).compact.first; puts "#{j["metadata"]["name"]} #{j["spec"]["activeDeadlineSeconds"].to_i}"' "$TMP/job.yaml")
  [[ -n $JOB && $JOB_DEADLINE -gt 0 ]] || die "一次性 Job 的名稱／activeDeadlineSeconds 讀不到"
  echo "  一次性 Job ${JOB} 的設定檢查通過"
fi
[[ ${RENDER_ONLY:-} == yes ]] && { echo "（RENDER_ONLY：不連 cluster）"; exit 0; }

# kget <輸出檔> <kubectl get 參數…>：0＝取得、1＝NotFound；其他錯誤直接中止並顯示原因
kget() {
  local out=$1; shift
  if "${K[@]}" get "$@" > "$out" 2> "$TMP/kget.err"; then return 0; fi
  grep -q '(NotFound)' "$TMP/kget.err" && return 1
  cat "$TMP/kget.err" >&2; die "kubectl get $* 失敗（不是 NotFound，見上）"
}
# release 狀態（helm history：helm 3／4 都能用）。輸出「最新 revision、狀態、helm upgrade 的基準 revision、最後成功的 revision、chart」；不存在時輸出空
rel_state() {
  if "${H[@]}" -n "$NS" history "$RELEASE" -o json > "$TMP/hist.json" 2> "$TMP/hist.err"; then
    ruby -rjson -e 'h = JSON.parse(File.read(ARGV[0])).sort_by { |r| r["revision"].to_i }; l = h.last
      ok = h.select { |r| %w[deployed superseded].include?(r["status"]) }.map { |r| r["revision"].to_i }.max
      base = (h.reverse.find { |r| r["status"] == "deployed" } || (%w[failed superseded].include?(l["status"]) ? l : nil))
      puts [l["revision"], l["status"], base ? base["revision"] : "-", ok || "-", l["chart"], l["updated"].to_s.delete(" ")].join(" ")' "$TMP/hist.json" || die "解析 helm history 失敗"
  elif grep -q 'release: not found' "$TMP/hist.err"; then :
  else cat "$TMP/hist.err" >&2; die "helm history 失敗（見上）"; fi
}
# live_script_matches：線上匯出腳本 ConfigMap（全部 key）＝這份 render
live_script_matches() {
  kget "$TMP/live-cm.yaml" -n "$NS" configmap "$SCRIPT_CM" -o yaml || { echo "  ❌ 線上沒有 ConfigMap ${SCRIPT_CM}"; return 1; }
  ruby "$TMP/cmdata.rb" live "$TMP/live-cm.yaml" > "$TMP/cm.live" || die "解析線上 ConfigMap 失敗"
  diff -q "$TMP/cm.live" "$TMP/cm.new" > /dev/null
}

run_job() {  # 建一次性 Job、等 pod 起來、跟著 log、回報成敗
  echo "=== RUN=${RUN}：Job ${JOB}"
  live_script_matches || die "線上的匯出腳本跟這份 render 不同：先 CONFIRM=yes 部署，再跑 RUN"
  echo "  ✅ 線上匯出腳本＝這份 render"
  "${K[@]}" create -f "$TMP/job.yaml" || die "建立 Job 失敗"
  echo "  （中途按 Ctrl-C 不會停掉 Job；之後可用 kubectl --context \"${KCTX}\" -n ${NS} logs job/${JOB} 看結果）"
  local i phase=""
  for i in $(seq 1 60); do   # 最多 5 分鐘等 pod 開始跑（含拉 image）
    phase=$("${K[@]}" -n "$NS" get pods -l "job-name=${JOB}" -o jsonpath='{.items[0].status.phase}' 2>/dev/null || true)
    [[ $phase == Running || $phase == Succeeded || $phase == Failed ]] && break
    if ((i == 12)) && [[ -z $phase ]]; then   # 1 分鐘還沒有 pod：多半是 admission 擋掉，原因在 Job 的事件
      echo "  ⚠️  1 分鐘還沒有 pod，Job 的事件："; "${K[@]}" -n "$NS" describe job "$JOB" | sed -n '/^Events:/,$p' | sed 's/^/    /'
    fi
    sleep 5
  done
  if [[ $phase != Running && $phase != Succeeded && $phase != Failed ]]; then
    "${K[@]}" -n "$NS" describe job "$JOB" | sed -n '/^Events:/,$p' | sed 's/^/    /'
    "${K[@]}" -n "$NS" describe pods -l "job-name=${JOB}" | sed -n '/^Events:/,$p' | sed 's/^/    /' || true
    echo "  ⚠️  Job ${JOB} 還在（之後 pod 起得來就會照跑）。要放棄這次：kubectl --context \"${KCTX}\" -n ${NS} delete job ${JOB}"
    echo "     要繼續等：kubectl --context \"${KCTX}\" -n ${NS} logs -f job/${JOB}。在它結束或刪掉之前，不要再跑同一個 RUN（兩個 Job 會同時寫同一組檔）"
    die "5 分鐘內 pod 沒有開始跑（狀態：${phase:-沒有 pod}），見上面的事件"
  fi
  echo "--- log："
  "${K[@]}" -n "$NS" logs -f "job/${JOB}" | sed 's/^/  /' || true
  # log 串流可能因連線中斷提早結束：Job 的終態另外等，期限＝Job 的 activeDeadlineSeconds＋2 分鐘（從現在起算，寬鬆一點）
  local st="" waited=0 limit=$((JOB_DEADLINE + 120)) noted=""
  while :; do
    st=$("${K[@]}" -n "$NS" get job "$JOB" -o jsonpath='{.status.succeeded}/{.status.failed}' 2>/dev/null || true)
    [[ $st == 1/* ]] && { echo "  ✅ Job ${JOB} 成功"; return 0; }
    if [[ $st =~ /[1-9] ]]; then
      echo "  ❌ Job ${JOB} 失敗。pod 狀態與事件（容器沒啟動就失敗時，原因在這裡）："
      "${K[@]}" -n "$NS" get pods -l "job-name=${JOB}" -o jsonpath='{range .items[*]}    {.metadata.name} phase={.status.phase} reason={.status.reason} message={.status.message}{range .status.containerStatuses[*]} 容器結束={.state.terminated.reason}/exit {.state.terminated.exitCode}{end}{"\n"}{end}' || true
      "${K[@]}" -n "$NS" describe pods -l "job-name=${JOB}" | sed -n '/^Events:/,$p' | sed 's/^/    /' || true
      die "Job ${JOB} 失敗（看上面 log 的 FATAL 與 pod 狀態）"
    fi
    ((waited < limit)) || die "等了 ${limit} 秒 Job ${JOB} 還沒結束（${st}）：kubectl --context \"${KCTX}\" -n ${NS} get job ${JOB}；不要另外再建一個同日期的 Job"
    [[ -n $noted ]] || { echo "  （log 串流已結束、Job 還沒有結果，每 10 秒查一次，最多 ${limit} 秒）"; noted=1; }
    sleep 10; waited=$((waited + 10))
  done
}

echo "=== 2. cluster 前置條件（唯讀）"
if kget "$TMP/secret.json" -n "$NS" secret "$SECRET" -o json; then
  ruby -rjson -e 'exit(JSON.parse(File.read(ARGV[0])).dig("data", "password").to_s.empty? ? 1 : 0)' "$TMP/secret.json" \
    && echo "  ✅ Secret ${NS}/${SECRET} 有 password（內容不顯示）" || die "Secret ${NS}/${SECRET} 沒有 password（用 scripts/ch-app-users.sh 產生）"
else die "沒有 Secret ${NS}/${SECRET}（用 scripts/ch-app-users.sh，SECRET_NS=sre-signoz 產生）"; fi
rm -f "$TMP/secret.json"
echo "  （ClickHouse 能不能連、S3 權限夠不夠，本腳本看不到：用 RUN=probe 驗證）"

echo "=== 3. 差異"
state=$(rel_state)
deletes=0
if [[ -z $state ]]; then
  echo "  （release ${RELEASE} 還不存在：這次是全新安裝，會建立：）"
  ruby -ryaml -e 'YAML.load_stream(File.read(ARGV[0])).compact.each { |d| puts "    #{d["kind"]}/#{d["metadata"]["name"]}" }' "$TMP/render.yaml"
  for o in "configmap/${SCRIPT_CM}" "cronjob/${CRONJOB}"; do
    kget /dev/null -n "$NS" "$o" -o name && die "${NS}/${o} 已存在但不屬於 helm release ${RELEASE}（誰建的？先確認再處理）"
  done
  rollback="首次安裝失敗：必要時 helm --kube-context \"${KCTX}\" -n ${NS} uninstall ${RELEASE}"
else
  read -r cur_rev cur_status base_rev good_rev cur_chart _ <<< "$state"
  echo "  目前 release：revision ${cur_rev}（${cur_chart}，${cur_status}）"
  case $cur_status in
    deployed|failed|superseded) ;;
    pending-*|uninstalling) die "release 狀態是 ${cur_status}：有其他 helm 操作進行中或卡住，先確認再處理";;
    *) die "release 狀態是 ${cur_status}：本腳本不處理，先確認再處理";;
  esac
  [[ $base_rev != - ]] || die "找不到 helm upgrade 會用的基準 revision，先確認再處理"
  if [[ $good_rev != - ]]; then rollback="退回最後成功的版本：helm --kube-context \"${KCTX}\" -n ${NS} rollback ${RELEASE} ${good_rev}"
  else rollback="這個 release 還沒有成功部署過：必要時 helm --kube-context \"${KCTX}\" -n ${NS} uninstall ${RELEASE}"; fi
  "${H[@]}" -n "$NS" get manifest "$RELEASE" --revision "$base_rev" > "$TMP/prev.yaml" || die "helm get manifest 失敗"
  echo "  3a. helm 會做的變更（基準 revision ${base_rev} → 這次 render）："
  rc=0; ruby "$TMP/relmanifest.rb" "$TMP/prev.yaml" "$TMP/render.yaml" || rc=$?
  case $rc in 0) ;; 3) deletes=1; echo "  ⚠️  這次會刪除上面標示的物件。確定要刪，部署時加 ALLOW_DELETE=yes";; *) die "比對 release manifest 失敗";; esac
  rc=0; "${K[@]}" -n "$NS" diff -f "$TMP/render.yaml" > "$TMP/live.diff" 2>&1 || rc=$?
  case $rc in
    0) echo "  3b. ✅ 線上狀態與 render 相同";;
    1) echo "  3b. 線上狀態 vs render（kubectl diff；可能帶 last-applied 註記之類的雜訊）："; sed 's/^/      /' "$TMP/live.diff";;
    *) cat "$TMP/live.diff"; die "kubectl diff 失敗（結束碼 ${rc}）";;
  esac
fi

if [[ ${CONFIRM:-} != yes ]]; then
  if [[ -n $RUN ]]; then
    [[ -n $state ]] || die "release 還不存在：先 CONFIRM=yes 部署"
    run_job; exit 0
  fi
  echo; echo "（沒有 CONFIRM=yes：只檢查、不部署。確認差異沒問題後加 CONFIRM=yes 重跑）"; exit 0
fi
((deletes == 0)) || [[ ${ALLOW_DELETE:-} == yes ]] || die "這次會刪除物件（見 3a），要部署請加 ALLOW_DELETE=yes"
state_now=$(rel_state)   # 獨立一行：rel_state 失敗（die 在 $() 子 shell 裡）時 set -e 才會中止，不會變成空字串跟「不存在」比對成功
[[ $state_now == "$state" ]] || die "release 在檢查之後被改過（原本：${state:-不存在}）：重跑一次檢查"

echo "=== 4. helm upgrade --install（chart 與 values 用上面檢查過的快照）"
"${H[@]}" upgrade --install "$RELEASE" "$CHART" -n "$NS" -f "$V" --wait --timeout 5m || die "helm 失敗。${rollback}"

echo "=== 5. 部署後檢查"
post=0
if live_script_matches; then echo "  ✅ 線上匯出腳本 ConfigMap（全部 key）＝render"; else echo "  ❌ 線上匯出腳本 ConfigMap 與 render 不同"; post=1; fi
if kget "$TMP/live-cj.json" -n "$NS" cronjob "$CRONJOB" -o json; then
  got=$(ruby -rjson -e 'j = JSON.parse(File.read(ARGV[0]))["spec"]; puts "#{j["suspend"] == true} tz=#{j["timeZone"] || "-"} #{j["schedule"]}"' "$TMP/live-cj.json")
  if [[ $got == "$want_suspend tz=- 0 20 * * *" ]]; then echo "  ✅ 線上 CronJob：suspend=${want_suspend}、schedule 0 20 * * *、沒有 timeZone（UTC）"
  else echo "  ❌ 線上 CronJob 是「${got}」，應為「${want_suspend} tz=- 0 20 * * *」（timeZone 不是 helm 管的欄位時，可能是有人手動加的）"; post=1; fi
else echo "  ❌ 線上沒有 CronJob ${CRONJOB}"; post=1; fi
((post == 0)) || die "部署後檢查沒過（見上）。${rollback}"
if [[ -n $RUN ]]; then run_job; fi
echo "完成。"
