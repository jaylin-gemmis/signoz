# run.sh signoz 用：對本機 SigNoz（query-service 以只讀 signoz_query 連 ClickHouse）打一輪 UI 常用的 API，確認新版 SigNoz＋新版
# ClickHouse＋我們的帳號權限下都能回資料。只連本機容器；帳號是本機測試用（第一次建立，存在 <state> 檔）。
# 用法：ruby signoz-smoke.rb <base url> <state json> [dashboard json …]
#   dashboard：v1 匯出檔或 v2（/api/v2/dashboards/<id> 原樣）；每個面板查詢帶入變數後經 v5 query_range 執行（見檔尾）。
require "net/http"
require "json"
require "securerandom"

BASE = ARGV[0] or abort "usage: signoz-smoke.rb <base> <state> [dashboards…]"
STATE = ARGV[1]
DASHBOARDS = ARGV[2..-1]
$fail = 0

def http(method, path, body = nil, token = nil)
  uri = URI("#{BASE}#{path}")
  req = (method == :get ? Net::HTTP::Get : Net::HTTP::Post).new(uri)
  req["Content-Type"] = "application/json"
  req["Authorization"] = "Bearer #{token}" if token
  req.body = JSON.generate(body) if body
  res = Net::HTTP.start(uri.host, uri.port, read_timeout: 120) { |h| h.request(req) }
  [res.code.to_i, (JSON.parse(res.body) rescue { "raw" => res.body.to_s[0, 300] })]
end

def check(label, ok, detail = "")
  puts "  #{ok ? '✅' : '❌'} #{label}#{detail.empty? ? '' : "：#{detail}"}"
  $fail = 1 unless ok
end

# --- 帳號（第一次註冊；之後沿用）
st = File.exist?(STATE) ? JSON.parse(File.read(STATE)) : nil
unless st
  st = { "email" => "chnv-admin@example.test", "password" => "Chnv-" + SecureRandom.alphanumeric(20) }
  code, j = http(:post, "/api/v1/register", { name: "chnv", orgDisplayName: "chnv", email: st["email"], password: st["password"] })
  abort "註冊失敗：#{code} #{j}" unless code == 200
  File.write(STATE, JSON.generate(st)); File.chmod(0o600, STATE)
end
_, ctx = http(:get, "/api/v2/sessions/context?email=#{st['email']}&ref=http://localhost")
org = ctx.dig("data", "orgs", 0, "id") or abort "取不到 org：#{ctx}"
code, j = http(:post, "/api/v2/sessions/email_password", { email: st["email"], password: st["password"], orgId: org })
TOKEN = j.dig("data", "accessToken") or abort "登入失敗：#{code} #{j}"

now = (Time.now.to_f * 1000).to_i
S, E = now - 3600_000, now
def qr(spec_list, request_type, extra = {})
  http(:post, "/api/v5/query_range", { schemaVersion: "v1", start: S, end: E, requestType: request_type,
                                        compositeQuery: { queries: spec_list } }.merge(extra), TOKEN)
end
def rows_of(j)
  r = j.dig("data", "data", "results", 0) || {}
  (r["rows"] || r["data"] || r["aggregations"] || r["columns"] || []).size
end
def err_of(code, j); "HTTP #{code} #{(j.is_a?(Hash) ? (j["error"] || j["raw"] || j) : j).to_s[0, 200]}"; end

# --- builder 查詢（UI 的 Traces／Logs／Metrics Explorer）
code, j = qr([{ type: "builder_query", spec: { name: "A", signal: "traces", limit: 20, order: [{ key: { name: "timestamp" }, direction: "desc" }] } }], "raw")
trace_id = j.dig("data", "data", "results", 0, "rows", 0, "data", "trace_id")
check("Traces 列表", code == 200 && rows_of(j) > 0, code == 200 ? "#{rows_of(j)} 筆" : err_of(code, j))
code, j = qr([{ type: "builder_query", spec: { name: "A", signal: "traces", stepInterval: 60,
  aggregations: [{ expression: "count()" }, { expression: "p99(duration_nano)" }],
  filter: { expression: "game.operator_id = 'op-0' AND has_error = true" },
  groupBy: [{ name: "service.name", fieldContext: "resource" }] } }], "time_series")
check("Traces 彙總（屬性篩選＋group by）", code == 200 && rows_of(j) > 0, code == 200 ? "" : err_of(code, j))
code, j = qr([{ type: "builder_query", spec: { name: "A", signal: "logs", limit: 20, order: [{ key: { name: "timestamp" }, direction: "desc" }] } }], "raw")
check("Logs 列表", code == 200 && rows_of(j) > 0, code == 200 ? "#{rows_of(j)} 筆" : err_of(code, j))
code, j = qr([{ type: "builder_query", spec: { name: "A", signal: "logs", stepInterval: 60, aggregations: [{ expression: "count()" }],
  filter: { expression: "severity_text = 'ERROR' AND body CONTAINS 'spin'" } } }], "time_series")
check("Logs 彙總（body 篩選）", code == 200 && rows_of(j) > 0, code == 200 ? "" : err_of(code, j))
code, j = qr([{ type: "builder_query", spec: { name: "A", signal: "metrics", stepInterval: 60,
  aggregations: [{ metricName: "chnv_inflight", timeAggregation: "avg", spaceAggregation: "avg" }] } }], "time_series")
check("Metrics 查詢（collector 寫進的 gauge 查得到）", code == 200 && rows_of(j) > 0, code == 200 ? "#{rows_of(j)} 個序列" : err_of(code, j))
code, j = qr([{ type: "clickhouse_sql", spec: { name: "A", query: "SELECT serviceName AS service, count() AS value FROM signoz_traces.distributed_signoz_index_v3 WHERE timestamp >= toDateTime64({{.start_datetime}}, 9) GROUP BY service" } }], "scalar")
check("ClickHouse SQL 面板（Distributed 跨 replica）", code == 200, code == 200 ? "" : err_of(code, j))
code, j = qr([{ type: "clickhouse_sql", spec: { name: "A", query: "SELEC broken FROM" } }], "scalar")
check("無效 SQL 被 SigNoz 擋下（reject_invalid_clickhousesql）", code >= 400, "HTTP #{code}")

# --- 其他頁面
code, j = http(:post, "/api/v1/services", { start: (S * 1_000_000).to_s, end: (E * 1_000_000).to_s, tags: [] }, TOKEN)
svc = j.is_a?(Hash) ? j["data"] : j
check("Services 頁", code == 200 && svc.is_a?(Array) && !svc.empty?, code == 200 ? "#{svc.is_a?(Array) ? svc.size : 0} 個服務" : err_of(code, j))
if trace_id
  code, j = http(:post, "/api/v2/traces/waterfall/#{trace_id}", {}, TOKEN)
  check("Trace 詳情（waterfall）", code == 200, code == 200 ? "" : err_of(code, j))
  code, j = http(:post, "/api/v2/traces/flamegraph/#{trace_id}", {}, TOKEN)
  check("Trace 詳情（flamegraph）", code == 200, code == 200 ? "" : err_of(code, j))
end
code, j = http(:get, "/api/v1/fields/keys?signal=traces&searchText=game", nil, TOKEN)
check("欄位 key 建議", code == 200, code == 200 ? "" : err_of(code, j))
code, j = http(:get, "/api/v1/fields/values?signal=traces&name=service.name&searchText=", nil, TOKEN)
check("欄位 value 建議", code == 200, code == 200 ? "" : err_of(code, j))
code, j = http(:get, "/api/v2/settings/ttl?type=traces", nil, TOKEN)
code, j = http(:get, "/api/v1/settings/ttl?type=traces", nil, TOKEN) if code == 404
check("設定頁（保留期，讀 system.disks）", code == 200, code == 200 ? "" : err_of(code, j))

# --- dashboard 面板：v1（widgets，舊匯出檔）與 v2（Perses：spec.panels，/api/v2/dashboards/<id> 原樣存檔）都吃。
#   ClickHouse SQL、Builder、Composite 查詢原封不動送 v5 query_range（SigNoz 0.156 預設會拒絕無效／不允許的 SQL），
#   v2 的 QueryVariable（變數下拉選單的 SQL）也一起跑。結果只檢查「被接受並執行成功」，本機資料不是線上資料。
VARS = { "Environment" => ["prod"], "Country" => ["SG", "TH"], "Region_Name" => ["Bangkok"], "Region" => ["Bangkok"], "Game" => ["game-a"],
         "Operator_id" => ["op-0", "op-1"], "device" => ["mobile"], "country" => ["Thailand"], "route" => ["/"], "locale" => ["th"], "release" => ["1.0.0"] }
VTYPE = { "signoz/DynamicVariable" => "dynamic", "signoz/QueryVariable" => "query", "signoz/CustomVariable" => "custom" }
def run_items(items, vars)
  ok = bad = 0
  items.each do |title, rt, queries|
    code, j = qr(queries, rt, { variables: vars })
    if code == 200 then ok += 1
    else bad += 1; puts "     ❌ #{title}：#{err_of(code, j)}" end
  end
  [ok, bad]
end
DASHBOARDS.each do |path|
  raw = JSON.parse(File.read(path)); d = raw["data"] || raw
  items = []   # [標題, requestType, v5 queries]
  if d.dig("spec", "panels")   # v2 / Perses
    name = d.dig("spec", "display", "name") || File.basename(path)
    vars = {}
    (d.dig("spec", "variables") || []).each do |v|
      n = v.dig("spec", "name"); k = v.dig("spec", "plugin", "kind")
      vars[n] = { type: VTYPE[k] || "query", value: VARS[n] || ["chnv"] }
      q = v.dig("spec", "plugin", "spec", "queryValue")
      items << ["變數 #{n} 的選單 SQL", "scalar", [{ type: "clickhouse_sql", spec: { name: "A", query: q } }]] if q.to_s.strip != ""
    end
    d["spec"]["panels"].each_value do |p|
      title = p.dig("spec", "display", "name").to_s
      (p.dig("spec", "queries") || []).each do |q|
        pl = q.dig("spec", "plugin") || {}; sp = pl["spec"] || {}
        qs = case pl["kind"]
             when "signoz/ClickHouseSQL" then [{ type: "clickhouse_sql", spec: sp }]
             when "signoz/BuilderQuery" then [{ type: "builder_query", spec: sp }]
             when "signoz/PromQL" then [{ type: "promql", spec: sp }]
             when "signoz/CompositeQuery" then sp["queries"] || []
             else puts "     ⚠️  #{title}：不認得的查詢種類 #{pl['kind']}，略過"; []
             end
        # disabled 只是「不顯示」：UI 照樣送出（formula 會引用它們），所以原樣送，不過濾
        items << [title.empty? ? "(無標題)" : title, q["kind"] || "scalar", qs] unless qs.empty?
      end
    end
  else   # v1：只有 widgets[].query.clickhouse_sql
    name = File.basename(path)
    vars = VARS.transform_values { |v| { type: "query", value: v } }
    d["widgets"].each do |w|
      (w.dig("query", "clickhouse_sql") || []).each do |q|
        next if q["query"].to_s.strip.empty? || q["disabled"]
        rt = { "graph" => "time_series", "bar" => "time_series", "table" => "scalar", "pie" => "scalar", "value" => "scalar" }[w["panelTypes"]] || "scalar"
        items << ["#{w['title']}（#{q['name']}）", rt, [{ type: "clickhouse_sql", spec: { name: q["name"] || "A", query: q["query"] } }]]
      end
    end
  end
  ok, bad = run_items(items, vars)
  check("dashboard「#{name}」的查詢", bad == 0 && ok > 0, "#{ok} 個成功、#{bad} 個失敗")
end
exit $fail
