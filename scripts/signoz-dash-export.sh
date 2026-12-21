#!/usr/bin/env bash
# 唯讀：用 SigNoz v2 dashboard API 一次匯出「所有」dashboard（含全部面板、變數、版面），存成 v2 原樣 JSON。
#   搬家用：匯出舊 cluster → scripts/ch-newver/run.sh 本機 0.156 驗證每個面板查詢 → 匯入新 cluster。
#   API key 讀 ~/.claude.json 的 mcpServers.signoz.env（SIGNOZ_API_KEY、SIGNOZ_URL），不印出 key；Viewer 權限就夠。
#   輸出到 signoz/dashboards/export-<時間>/（signoz/dashboards/ 在 .gitignore，不進 git；目錄 700）。
# 用法：bash scripts/signoz-dash-export.sh             SIGNOZ_URL=https://… 可覆寫來源
#   匯入（12/21 本機 0.156 實測）：POST /api/v2/dashboards，body 只送 data 裡的 schemaVersion、image、name、tags、spec（id／org／時間由新站產生），
#     讀回的 spec 與原檔完全相同；變數設定一併保留。
#   本機驗證：CHNV_DASHBOARD=$(ls -d signoz/dashboards/export-<時間>/*.json | paste -sd: -) bash scripts/ch-newver/run.sh signoz
set -euo pipefail
# 內嵌 ruby -e 有中文字面：不論操作人員的 locale（LC_ALL=C 時 Ruby 會當 US-ASCII 報 invalid multibyte char），原始碼一律當 UTF-8
export RUBYOPT="-Ku${RUBYOPT:+ $RUBYOPT}"
cd "$(dirname "$0")/.."
read -r K U < <(ruby -rjson -e 'e = JSON.parse(File.read(File.expand_path("~/.claude.json")))["mcpServers"]["signoz"]["env"]; puts "#{e.fetch("SIGNOZ_API_KEY")} #{e["SIGNOZ_URL"]}"' 2>/dev/null) \
  || { echo "讀不到 ~/.claude.json 的 mcpServers.signoz.env.SIGNOZ_API_KEY"; exit 1; }
URL=${SIGNOZ_URL:-$U}
[[ -n $URL ]] || { echo "沒有 SIGNOZ_URL"; exit 1; }
OUT=signoz/dashboards/export-$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT" && chmod 700 "$OUT"
api() {  # api <路徑> <輸出檔>：key 經 stdin 的 curl 設定檔傳入，不出現在指令列（ps 看不到）
  # -q 必須是第一個參數：不讀使用者的 ~/.curlrc（裡面若有 verbose／trace 會把 key 的 header 印出來）
  printf 'header = "SIGNOZ-API-KEY: %s"\n' "$K" | curl -q -sS -m 60 -K - -o "$2" -w '%{http_code}' "$URL$1"
}
code=$(api /api/v2/dashboards "$OUT/.list.json") || { echo "連不到 $URL"; exit 1; }
[[ $code == 200 ]] || { echo "列 dashboard 失敗：HTTP $code $(head -c 200 "$OUT/.list.json")"; exit 1; }
# 先完整解析、驗證清單（每筆都要有 id），成功才開始下載：process substitution 裡 ruby 的失敗不會傳回 while，會只匯出一部分還回 0
ruby -rjson -e '
  l = JSON.parse(File.read(ARGV[0])).dig("data", "dashboards")
  abort "清單格式不對（沒有 data.dashboards 陣列）" unless l.is_a?(Array)
  bad = l.each_index.reject { |i| l[i].is_a?(Hash) && l[i]["id"].to_s =~ /\A[A-Za-z0-9-]+\z/ }
  abort "清單第 #{bad.join(",")} 筆沒有合法 id" unless bad.empty?
  l.each { |d| puts [d["id"], d["name"].to_s.gsub(/[^A-Za-z0-9._-]/, "_")].join("\t") }' "$OUT/.list.json" > "$OUT/.list.tsv" \
  || { echo "dashboard 清單解析失敗"; rm -f "$OUT/.list.json" "$OUT/.list.tsv"; exit 1; }
n=0 bad=0
# 檢查是完整 v2 dashboard（有 spec.panels）並印摘要；失敗回非 0
SUMMARY_RB=$(mktemp); trap 'rm -f "$SUMMARY_RB"' EXIT
cat > "$SUMMARY_RB" <<'RUBY'
d = (JSON.parse(File.read(ARGV[0]))["data"] rescue nil)
exit 1 unless d && d.dig("spec", "panels")
puts "  ✅ #{d.dig("spec", "display", "name")}（#{d.dig("spec", "panels").size} 個面板、#{(d.dig("spec", "variables") || []).size} 個變數）"
RUBY
while IFS=$'\t' read -r id name; do
  f="$OUT/${name}-${id}.json"
  code=$(api "/api/v2/dashboards/$id" "$f") || code=000
  if [[ $code == 200 ]] && ruby -rjson "$SUMMARY_RB" "$f"; then
    n=$((n + 1))
  else
    bad=$((bad + 1)); echo "  ❌ ${name}（${id}）：HTTP ${code}"; rm -f "$f"
  fi
done < "$OUT/.list.tsv"
total=$(wc -l < "$OUT/.list.tsv" | tr -d ' ')
rm -f "$OUT/.list.json" "$OUT/.list.tsv"; unset K
echo "匯出 ${n} 個 dashboard 到 ${OUT}/$([[ $bad -gt 0 ]] && echo "，${bad} 個失敗")"
[[ $bad -eq 0 && $n -gt 0 && $n -eq $total ]]
