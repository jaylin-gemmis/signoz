# run.sh ingest 用：對 collector 的 OTLP/HTTP 送一批測試資料（traces／logs／metrics，時間戳是現在）。
# 欄位形狀仿線上（service.name、game.* 屬性、HTTP span、帶 events 的錯誤 span、JSON body 的 log），讓 MV、BI 匯出、
# SigNoz 查詢都有資料可讀。用法：ruby otlp-sample.rb http://127.0.0.1:14318
require "net/http"
require "json"
require "securerandom"

base = ARGV[0] or abort "usage: otlp-sample.rb <collector base url>"
now = (Time.now.to_f * 1e9).to_i
def attr(k, v)
  val = case v
        when Integer then { intValue: v.to_s }
        when Float then { doubleValue: v }
        when true, false then { boolValue: v }
        else { stringValue: v.to_s }
        end
  { key: k, value: val }
end

def post(base, path, body)
  uri = URI("#{base}#{path}")
  res = Net::HTTP.post(uri, JSON.generate(body), "Content-Type" => "application/json")
  abort "#{path}: HTTP #{res.code} #{res.body}" unless res.code.to_i == 200
  puts "  #{path}: HTTP 200"
end

services = %w[game-server wallet-service lobby-api]
spans_by_service = services.map do |svc|
  spans = []
  40.times do |i|
    trace_id = SecureRandom.hex(16)
    root = SecureRandom.hex(8)
    start = now - (i * 30 + rand(10)) * 1_000_000_000
    dur = (5 + rand(300)) * 1_000_000
    err = (i % 10).zero?
    spans << {
      traceId: trace_id, spanId: root, name: "POST /api/v1/spin", kind: 2,
      startTimeUnixNano: start.to_s, endTimeUnixNano: (start + dur).to_s,
      attributes: [attr("http.request.method", "POST"), attr("http.route", "/api/v1/spin"), attr("http.response.status_code", err ? 500 : 200),
                   attr("game.operator_id", "op-#{i % 7}"), attr("game.member_id", "m-#{i}"), attr("game.bet", 1.5 * i), attr("game.free_spin", i.even?),
                   attr("url.full", "https://api.example.test/api/v1/spin?x=#{i}"), attr("server.address", "api.example.test")],
      events: err ? [{ timeUnixNano: (start + dur / 2).to_s, name: "exception",
                       attributes: [attr("exception.type", "TimeoutError"), attr("exception.message", "upstream timeout #{i}")] }] : [],
      status: err ? { code: 2, message: "upstream timeout" } : { code: 1 }
    }
    spans << {
      traceId: trace_id, spanId: SecureRandom.hex(8), parentSpanId: root, name: "SELECT wallet", kind: 3,
      startTimeUnixNano: (start + 1_000_000).to_s, endTimeUnixNano: (start + dur - 1_000_000).to_s,
      attributes: [attr("db.system", "mysql"), attr("db.name", "wallet"), attr("db.operation", "SELECT")], status: { code: 0 }
    }
  end
  { resource: { attributes: [attr("service.name", svc), attr("deployment.environment", "chnv-test"), attr("host.name", "local")] },
    scopeSpans: [{ scope: { name: "chnv", version: "1.0" }, spans: spans }] }
end
# 前端 session（prod、昨天）：session_funnel_mv → session_funnel_5m → operator_country 字典（只算「今天以前」的 prod）
yday = now - 26 * 3600 * 1_000_000_000
session_spans = 60.times.flat_map do |i|
  sid = "s-#{i}"
  base_attrs = [attr("game.session_id", sid), attr("game.operator_id", "op-#{i % 3}"),
                attr("geo.country_iso_code", i % 5 == 0 ? "SG" : "TH"), attr("geo.region_name", "Bangkok")]
  t = yday + i * 1_000_000_000
  [["init_to_startable", base_attrs + [attr("game.login_done", true)]], ["spin", base_attrs + [attr("spin.seq", 2)]]].map do |name, a|
    { traceId: SecureRandom.hex(16), spanId: SecureRandom.hex(8), name: name, kind: 1,
      startTimeUnixNano: t.to_s, endTimeUnixNano: (t + 500_000_000).to_s, attributes: a, status: { code: 0 } }
  end
end
spans_by_service << { resource: { attributes: [attr("service.name", "game-client"), attr("deployment.environment", "prod")] },
                      scopeSpans: [{ scope: { name: "chnv" }, spans: session_spans }] }
post(base, "/v1/traces", { resourceSpans: spans_by_service })

logs = services.map do |svc|
  recs = 30.times.map do |i|
    { timeUnixNano: (now - i * 1_000_000_000).to_s, severityNumber: i % 5 == 0 ? 17 : 9, severityText: i % 5 == 0 ? "ERROR" : "INFO",
      body: { stringValue: JSON.generate({ msg: "spin result", operator: "op-#{i % 7}", amount: i * 2.5, ok: i.odd? }) },
      attributes: [attr("game.operator_id", "op-#{i % 7}"), attr("log.source", "chnv")] }
  end
  { resource: { attributes: [attr("service.name", svc)] }, scopeLogs: [{ scope: { name: "chnv" }, logRecords: recs }] }
end
post(base, "/v1/logs", { resourceLogs: logs })

points = 10.times.map { |i| { timeUnixNano: (now - i * 10_000_000_000).to_s, asDouble: 100.0 + i, attributes: [attr("route", "/spin")] } }
metrics = [{
  resource: { attributes: [attr("service.name", "game-server")] },
  scopeMetrics: [{ scope: { name: "chnv" }, metrics: [
    { name: "chnv_requests_total", sum: { aggregationTemporality: 2, isMonotonic: true, dataPoints: points } },
    { name: "chnv_inflight", gauge: { dataPoints: points } },
    { name: "chnv_latency_ms", histogram: { aggregationTemporality: 2, dataPoints: [{
      timeUnixNano: now.to_s, startTimeUnixNano: (now - 60_000_000_000).to_s, count: "10", sum: 123.0,
      bucketCounts: %w[1 3 4 2 0], explicitBounds: [5.0, 10.0, 50.0, 100.0], attributes: [attr("route", "/spin")] }] } }
  ] }]
}]
post(base, "/v1/metrics", { resourceMetrics: metrics })
