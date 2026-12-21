# run.sh gateway 用：對 otel-gateway（新 cluster values 的 render）送「應該進」與「應該被擋」的測試資料，名稱都帶 run id，
# 之後由 run.sh 到 ClickHouse 查。用法：ruby gateway-probe.rb <gateway base url> <run id>
# 案例（名稱前綴 chnv-gw-<id>-）：
#   ok      official-web、CDN header by-connecting-ip=8.8.8.8、span 自帶偽造 client.address=1.1.1.1 與 geo.country_iso_code=XX
#           → 要進，client.address=8.8.8.8、geo.country_iso_code=US（防偽造＋GeoIP）
#   nohdr   official-web、沒有 CDN header、自帶 client.address=1.1.1.1 → 要進，但 client.address 被刪、沒有 geo
#   blocked service.name=chnv-probe（不在允許名單）→ 不該進（gateway 仍回 200）
#   future  official-web、時間戳 +2 小時 → 不該進
#   log     official-web 的 log、CDN header 8.8.8.8 → 要進，geo.country_iso_code=US
#   metric  game-S5G-H5-1 的 gauge chnv_gw_<id>_ok 要進；chnv-probe 的 chnv_gw_<id>_blocked 不該進
require "net/http"
require "json"
require "securerandom"

base, id = ARGV
abort "usage: gateway-probe.rb <base url> <run id>" unless base && id =~ /\A[a-z0-9]+\z/
now = (Time.now.to_f * 1e9).to_i
def attr(k, v)   # macOS 內建 Ruby 2.6：不能用 endless method
  { key: k, value: { stringValue: v.to_s } }
end

def post(base, path, body, headers = {})
  res = Net::HTTP.post(URI("#{base}#{path}"), JSON.generate(body), { "Content-Type" => "application/json" }.merge(headers))
  abort "#{path}: HTTP #{res.code} #{res.body}" unless res.code.to_i == 200
end

def span_req(svc, name, t, attrs)
  { resourceSpans: [{ resource: { attributes: [attr("service.name", svc)] },
                      scopeSpans: [{ scope: { name: "chnv" }, spans: [{
                        traceId: SecureRandom.hex(16), spanId: SecureRandom.hex(8), name: name, kind: 2,
                        startTimeUnixNano: t.to_s, endTimeUnixNano: (t + 5_000_000).to_s, attributes: attrs }] }] }] }
end

cdn = { "by-connecting-ip" => "8.8.8.8" }
spoof = [attr("client.address", "1.1.1.1"), attr("geo.country_iso_code", "XX")]
post(base, "/v1/traces", span_req("official-web", "chnv-gw-#{id}-ok", now, spoof), cdn)
post(base, "/v1/traces", span_req("official-web", "chnv-gw-#{id}-nohdr", now, [attr("client.address", "1.1.1.1")]))
post(base, "/v1/traces", span_req("chnv-probe", "chnv-gw-#{id}-blocked", now, []), cdn)
post(base, "/v1/traces", span_req("official-web", "chnv-gw-#{id}-future", now + 7_200_000_000_000, []), cdn)
post(base, "/v1/logs", { resourceLogs: [{ resource: { attributes: [attr("service.name", "official-web")] },
                                          scopeLogs: [{ scope: { name: "chnv" }, logRecords: [{
                                            timeUnixNano: now.to_s, severityNumber: 9, severityText: "INFO",
                                            body: { stringValue: "chnv-gw-#{id}-log" } }] }] }] }, cdn)
%w[game-S5G-H5-1 chnv-probe].each do |svc|
  m = svc == "chnv-probe" ? "blocked" : "ok"
  post(base, "/v1/metrics", { resourceMetrics: [{ resource: { attributes: [attr("service.name", svc)] },
                                                  scopeMetrics: [{ scope: { name: "chnv" }, metrics: [
                                                    { name: "chnv_gw_#{id}_#{m}", gauge: { dataPoints: [{ timeUnixNano: now.to_s, asDouble: 1.0 }] } }] }] }] })
end
puts "  送出 6 種案例（run id #{id}），gateway 全部回 200"
