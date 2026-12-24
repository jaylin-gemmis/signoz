#!/usr/bin/env bash
# 把 scripts/signoz-dash-export.sh 匯出的 v2 dashboard JSON 匯入 SigNoz（搬家：舊站匯出 → 新站匯入）。
#   預設只檢查（唯讀）：目標版本、key 權限、目標上已有哪些 dashboard，列出「會匯入／會略過」；CONFIRM=yes 才真的建立。
#   已存在同 name 或同顯示名稱的 dashboard 一律略過，不覆寫（重跑安全；要重匯先在 UI 刪掉舊的）。
#   每個建立後讀回比對 spec／name／tags／image 與原檔完全相同。
#
# 用法：
#   bash scripts/signoz-dash-import.sh signoz/dashboards/export-<時間>/*.json              檢查＋列計畫（唯讀）
#   CONFIRM=yes bash scripts/signoz-dash-import.sh signoz/dashboards/export-<時間>/*.json  匯入
#   SIGNOZ_URL=https://…（預設 https://signoz.dolanla.com）；EXPECT_VERSION=v0.156.（目標版本前綴，防止匯錯站，空字串＝不檢查）
# API key：執行時提示輸入（不顯示、不進指令列／環境變數／歷史）；stdin 不是終端時讀第一行。
#   0.156 的 key 在 Settings → Service Accounts：建一個 service account、給 Editor 角色、再建 key。Viewer 只能跑檢查。
# body 只送 schemaVersion、image、name、tags、spec（id／org／時間由新站產生；0.156 的 POST 拒絕未知欄位）。
set -euo pipefail
export RUBYOPT="-Ku${RUBYOPT:+ $RUBYOPT}"
die() { echo "❌ $*" >&2; exit 1; }

URL=${SIGNOZ_URL:-https://signoz.dolanla.com}
URL=${URL%/}
[[ $URL =~ ^https?://[A-Za-z0-9.-]+(:[0-9]+)?$ ]] || die "SIGNOZ_URL 要是 http(s)://主機[:port]（不含路徑），收到「${URL}」"
EXPECT=${EXPECT_VERSION-v0.156.}
[[ $# -gt 0 ]] || die "要給至少一個匯出檔（signoz/dashboards/export-<時間>/*.json）"

T=$(mktemp -d); trap 'rm -rf "$T"' EXIT

# ---- 1. 讀匯出檔、組 body（先全部檢查完，有一個不對就整批不動）
i=0
for f in "$@"; do
  [[ -f $f && -r $f ]] || die "讀不到 ${f}"
  i=$((i + 1))
  ruby -rjson -e '
    j = JSON.parse(File.read(ARGV[0])) rescue abort("  ❌ #{ARGV[0]}：不是 JSON")
    d = j.is_a?(Hash) && j.key?("data") ? j["data"] : j
    # Perses 的 spec.panels 是以面板 id 為鍵的物件（不是陣列）
    abort "  ❌ #{ARGV[0]}：不是 v2 dashboard（沒有 spec.panels）" unless d.is_a?(Hash) && d["spec"].is_a?(Hash) && d["spec"]["panels"].is_a?(Hash)
    abort "  ❌ #{ARGV[0]}：schemaVersion 是「#{d["schemaVersion"]}」，不是 v6" unless d["schemaVersion"] == "v6"
    abort "  ❌ #{ARGV[0]}：沒有 name" if d["name"].to_s.empty?
    tags = (d["tags"] || []).map { |t| { "key" => t["key"], "value" => t["value"] } }
    body = { "schemaVersion" => d["schemaVersion"], "image" => d["image"].to_s, "name" => d["name"], "tags" => tags, "spec" => d["spec"] }
    File.write(ARGV[1], JSON.generate(body))
    disp = d.dig("spec", "display", "name").to_s
    puts [d["name"], disp.empty? ? d["name"] : disp, d["spec"]["panels"].size, (d["spec"]["variables"] || []).size].join("\t")
  ' "$f" "$T/body.$i.json" > "$T/meta.$i.tsv" || exit 1
  printf '%s\n' "$f" > "$T/file.$i"
done
N=$i
# 輸入檔之間不能重名（否則第二個會在同一次執行裡被建成重複的）
#   name 與顯示名稱分開各自比（同一個檔 name＝顯示名稱不算重複），規則與第 5 步比對目標站相同
for col in 1 2; do
  dup=$(for k in $(seq 1 "$N"); do cut -f"$col" "$T/meta.$k.tsv"; done | sort | uniq -d | head -3)
  [[ -z $dup ]] || die "輸入檔裡有重複的$([[ $col == 1 ]] && echo " name" || echo "顯示名稱")：$(tr '\n' ' ' <<<"$dup")"
done

# ---- 2. 目標版本（不需 key）。EXPECT_VERSION= 空字串＝整段跳過。
#   SRE 入口之後會擋 /api/v1/version（307 → http://localhost）：被擋時改用 port-forward 直連（SIGNOZ_URL=http://127.0.0.1:<port>），
#   或用 kubectl 確認 image 版本後設 EXPECT_VERSION= 跳過；key 本身也是綁站的（別站的 key 會 401）。
if [[ -n $EXPECT ]]; then
  vcode=$(curl -q -sS -m 20 -o "$T/version.json" -w '%{http_code}' "$URL/api/v1/version") || die "連不到 ${URL}"
  [[ $vcode == 200 ]] || die "${URL}/api/v1/version 回 HTTP ${vcode}（入口擋了 version？改用 port-forward 直連，或確認版本後設 EXPECT_VERSION= 跳過）"
  ver=$(ruby -rjson -e 'puts JSON.parse(File.read(ARGV[0]))["version"].to_s' "$T/version.json" 2>/dev/null) || die "${URL}/api/v1/version 回的不是 JSON（入口擋了 version？同上）"
  [[ $ver == "$EXPECT"* ]] || die "目標 ${URL} 是 ${ver:-（無版本）}，不是預期的 ${EXPECT}*（匯錯站？確定要匯就設 EXPECT_VERSION）"
  echo "目標：${URL}（${ver}）"
else
  echo "目標：${URL}（EXPECT_VERSION 為空，未檢查版本）"
fi

# ---- 3. API key
if [[ -t 0 ]]; then
  IFS= read -r -s -p "API key（Editor 以上；輸入不顯示）: " K; echo
else
  IFS= read -r K || true
fi
[[ -n $K ]] || die "沒有輸入 API key"
# key 會寫進 curl 的設定檔語法（經 stdin），只允許 token 字元，避免引號／換行改寫設定
[[ $K =~ ^[A-Za-z0-9._~+/=-]+$ ]] || die "API key 含不允許的字元（複製時多了空白或引號？）"
api() {  # api <method> <路徑> <輸出檔> [body 檔]：key 經 stdin 的 curl 設定檔傳入，不出現在指令列
  local m=$1 p=$2 out=$3 body=${4:-}
  local -a extra=()
  [[ -z $body ]] || extra=(-H 'content-type: application/json' --data-binary "@$body")
  printf 'header = "SIGNOZ-API-KEY: %s"\n' "$K" | curl -q -sS -m 60 -K - -X "$m" ${extra[@]+"${extra[@]}"} -o "$out" -w '%{http_code}' "$URL$p"
}
errmsg() { ruby -rjson -e 'b = File.read(ARGV[0]) rescue ""; m = (JSON.parse(b).dig("error", "message") rescue nil); puts((m || b)[0, 300])' "$1"; }

# ---- 4. 目標上已有的 dashboard（分頁：0.156 每頁最多 200）
: > "$T/existing.tsv"
off=0
while :; do
  code=$(api GET "/api/v2/dashboards?limit=200&offset=${off}" "$T/list.json") || die "列 dashboard 失敗（連線）"
  case $code in
    200) ;;
    401) die "API key 無效（401）：key 打錯，或是別的站的 key" ;;
    403) die "列 dashboard 被拒（403）：key 沒有權限，或入口擋了來源 IP。伺服器訊息：$(errmsg "$T/list.json")" ;;
    *) die "列 dashboard 失敗：HTTP ${code} $(errmsg "$T/list.json")" ;;
  esac
  got=$(ruby -rjson -e '
    d = JSON.parse(File.read(ARGV[0]))["data"] or abort "清單格式不對"
    l = d["dashboards"]; abort "清單格式不對（沒有 dashboards 陣列）" unless l.is_a?(Array)
    File.open(ARGV[1], "a") { |o| l.each { |x| o.puts [x["id"], x["name"], x.dig("spec", "display", "name")].join("\t") } }
    puts "#{l.size} #{d["total"].to_i}"' "$T/list.json" "$T/existing.tsv") || die "解析 dashboard 清單失敗"
  read -r cnt total <<<"$got"
  off=$((off + cnt))
  [[ $cnt -gt 0 && $off -lt $total ]] || break
done
echo "目標上已有 $(wc -l < "$T/existing.tsv" | tr -d ' ') 個 dashboard"

# ---- 5. 計畫
todo=()
for k in $(seq 1 "$N"); do
  IFS=$'\t' read -r name disp panels vars < "$T/meta.$k.tsv"
  # 值經 ENVIRON 傳入（awk -v 會把反斜線當跳脫）；"" 接字串強制字串比較（避免 "100"＝"1e2" 這類數值比較）
  hit=$(N_="$name" D_="$disp" awk -F'\t' '($2 "") == (ENVIRON["N_"] "") || ($3 "") == (ENVIRON["D_"] "") { print $1; exit }' "$T/existing.tsv")
  if [[ -n $hit ]]; then
    echo "  ⏭  ${disp}（${name}）：目標已有同名 dashboard（id ${hit}），略過"
  else
    echo "  ➕ ${disp}（${name}）：${panels} 個面板、${vars} 個變數 → 匯入"
    todo+=("$k")
  fi
done
if [[ ${#todo[@]} -eq 0 ]]; then echo "沒有要匯入的"; exit 0; fi
if [[ ${CONFIRM:-} != yes ]]; then
  echo "以上為計畫（未變更）。確認後加 CONFIRM=yes 重跑。"
  exit 0
fi

# ---- 6. 匯入＋讀回比對
ok=0 bad=0
for k in "${todo[@]}"; do
  IFS=$'\t' read -r name disp _ _ < "$T/meta.$k.tsv"
  code=$(api POST /api/v2/dashboards "$T/resp.$k.json" "$T/body.$k.json") || code=000
  if [[ $code != 200 && $code != 201 ]]; then
    echo "  ❌ ${disp}：建立失敗 HTTP ${code} $(errmsg "$T/resp.$k.json")"
    [[ $code == 403 ]] && echo "     （403＝這把 key 不是 Editor 以上）"
    [[ $code == 000 ]] && echo "     （連線中斷或逾時：伺服器可能已經建立了，先不加 CONFIRM 重跑看它是否已列為「已存在」，再到 UI 確認內容）"
    bad=$((bad + 1)); continue
  fi
  id=$(ruby -rjson -e 'puts JSON.parse(File.read(ARGV[0])).dig("data", "id").to_s' "$T/resp.$k.json" 2>/dev/null || true)
  [[ $id =~ ^[A-Za-z0-9-]+$ ]] || { echo "  ❌ ${disp}：建立回 ${code} 但讀不到新 id"; bad=$((bad + 1)); continue; }
  code=$(api GET "/api/v2/dashboards/$id" "$T/back.$k.json") || code=000
  if [[ $code != 200 ]]; then
    echo "  ❌ ${disp}：已建立（id ${id}）但讀回失敗 HTTP ${code}"; bad=$((bad + 1)); continue
  fi
  if diffs=$(ruby -rjson -e '
      want = JSON.parse(File.read(ARGV[0])); got = JSON.parse(File.read(ARGV[1]))["data"]
      got["tags"] = (got["tags"] || []).map { |t| { "key" => t["key"], "value" => t["value"] } }
      got["image"] = got["image"].to_s
      out = []
      walk = lambda do |a, b, path|
        return if out.size >= 5
        if a.is_a?(Hash) && b.is_a?(Hash)
          (a.keys | b.keys).each { |key| walk.(a[key], b[key], "#{path}.#{key}") }
        elsif a.is_a?(Array) && b.is_a?(Array) && a.size == b.size
          a.each_index { |ix| walk.(a[ix], b[ix], "#{path}[#{ix}]") }
        elsif a != b
          out << "#{path}：原檔 #{a.to_json[0, 80]}／讀回 #{b.to_json[0, 80]}"
        end
      end
      %w[schemaVersion image name tags spec].each { |key| walk.(want[key], got[key], key) }
      puts out
      exit(out.empty? ? 0 : 1)' "$T/body.$k.json" "$T/back.$k.json"); then
    echo "  ✅ ${disp}：已建立（id ${id}），讀回與原檔相同"; ok=$((ok + 1))
  else
    echo "  ❌ ${disp}：已建立（id ${id}），但讀回與原檔不同（前 5 處）："; sed 's/^/       /' <<<"$diffs"; bad=$((bad + 1))
  fi
done
unset K
echo "匯入完成：成功 ${ok}、失敗 ${bad}"
[[ $bad -eq 0 ]]
