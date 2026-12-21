#!/usr/bin/env bash
# 新 cluster（sre-internal-eks）建 dashboard 用的 MV、operators／operator_country 字典、signoz_index_v3 的冷熱分層 TTL。
#   SQL 來源只有一份：clickhouse-init-chart（helm template 出 init.sql），這裡不另抄。
#   不用 chart 的 Job：新 CHI 的 default 只允許 pod 本機連線、也還沒有給 init 用的專屬帳號（見 sre-internal-eks/clickhouse.yaml users 註解），
#   所以以 kubectl exec 進第一顆 ClickHouse、用 default 執行（全部 ON CLUSTER，兩顆一起建）。
#   init.sql 每句都可重跑（IF NOT EXISTS／OR REPLACE／設同值），中途失敗修好後整份重跑即可。
#   注意：operators 字典是 IF NOT EXISTS——已存在時改 DAL 網址不會生效，本腳本會比對來源網址並報錯（要先 DROP 再重跑）。
#
# 用法（KCTX 必填，所有 kubectl 都帶它）：
#   KCTX=<context> bash scripts/ch-init-mv.sh                  前置檢查＋列出要建立的物件（唯讀）
#   KCTX=<context> CONFIRM=yes bash scripts/ch-init-mv.sh      執行 init.sql，再到兩顆逐一驗證（任何一項不符都非零結束）
#   KCTX=<context> VERIFY_ONLY=yes bash scripts/ch-init-mv.sh  不執行，只做驗證（事後複查用；唯讀，但會觸發字典重新載入）
#   DAL_URL=<網址> 可覆寫 operators 字典來源（預設 dal-gs.guardian.com；只接受 http(s)://主機[:埠]/路徑——會直接放進 SQL 字串）
# 前提：SigNoz migrator 已跑完（signoz_traces.signoz_index_v3 等表要先存在）。
set -euo pipefail
export RUBYOPT="-Ku${RUBYOPT:+ $RUBYOPT}"
cd "$(dirname "$0")/.."
NS=sre-clickhouse C=clickhouse PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
DAL_URL=${DAL_URL:-http://dal-gs.guardian.com:8080/api/v1/operators}
# signoz_index_v3 應有的 TTL（ClickHouse 正規化後的寫法；與 init.sql 的 MODIFY TTL 同義：30 天刪、3 天搬 s3）
WANT_TTL="toDateTime(timestamp) + toIntervalSecond(2592000), toDateTime(timestamp) + toIntervalSecond(259200) TO VOLUME 's3'"
die() { echo "!! $*" >&2; exit 1; }
[[ -n ${KCTX:-} ]] || die "要設 KCTX（例如 KCTX=arn:aws:eks:ap-southeast-1:327006267595:cluster/sre-internal-eks）"
# 會原樣放進 helm --set 與 SQL 單引號字串：只允許不需跳脫的字元（不含逗號、引號、反斜線、query string）
[[ $DAL_URL =~ ^https?://[A-Za-z0-9.-]+(:[0-9]+)?(/[A-Za-z0-9._~/-]*)?$ ]] || die "DAL_URL 格式不允許：${DAL_URL}"
K=(kubectl --context "$KCTX" -n "$NS")
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
# q <pod> <sql>：pod 內以 default 執行。不加 -i、stdin 接 /dev/null——否則 kubectl 會把呼叫端的 stdin
#   （例如 while-read 迴圈讀的清單）轉送進 pod 吃掉。失敗時印出完整的 ClickHouse 錯誤、回傳非零（呼叫端決定怎麼處理）。
q() { "${K[@]}" exec "$1" -c "$C" -- clickhouse-client -q "$2" < /dev/null 2> "$TMP/q.err" || { echo "  ---- $1 的 ClickHouse 錯誤：" >&2; cat "$TMP/q.err" >&2; return 1; }; }
# qv <變數名> <pod> <sql>：結果存進變數；失敗直接中止（用在前置檢查：$(…) 裡的 die 只會結束子 shell，所以不放在 echo 裡）
qv() { local _v; _v=$(q "$2" "$3") || die "$2 查詢失敗：${3:0:160}"; printf -v "$1" '%s' "$_v"; }

echo "=== 1. render init.sql（clickhouse-init-chart，DAL：${DAL_URL}）"
helm template ci clickhouse-init-chart --set "dictionary.url=${DAL_URL}" \
  | ruby -ryaml -e 'd = YAML.load_stream(STDIN.read).compact.find { |x| x["kind"] == "ConfigMap" && x.dig("data", "init.sql") } or abort "render 裡沒有 init.sql"; print d["data"]["init.sql"]' > "$TMP/init.sql"
grep -qF "URL '${DAL_URL}'" "$TMP/init.sql" || die "render 出的 init.sql 裡沒有 URL '${DAL_URL}'"
# 從 SQL 本身取出預期要有的物件與引擎（不寫死清單：chart 加了 MV，驗證會跟著加）
ruby -e '
  s = File.read(ARGV[0])
  re = /CREATE\s+(?:OR\s+REPLACE\s+)?(TABLE|MATERIALIZED\s+VIEW|DICTIONARY)\s+(?:IF\s+NOT\s+EXISTS\s+)?signoz_traces\.(\w+)/i
  objs = []
  s.scan(re) { objs << [$1.split.first.upcase, $2, $~.end(0)] }
  abort "init.sql 裡找不到 CREATE 語句" if objs.empty?
  objs.each_with_index do |(k, n, pos), i|
    eng = case k
          when "MATERIALIZED" then "MaterializedView"
          when "DICTIONARY" then "Dictionary"
          else s[pos...(objs[i + 1]&.last || s.size)][/\bENGINE\s*=\s*(\w+)/, 1] or abort "表 #{n} 找不到 ENGINE"
          end
    puts [k, n, eng].join("\t")
  end' "$TMP/init.sql" > "$TMP/expect.tsv"
grep -q $'^DICTIONARY\toperators\t' "$TMP/expect.tsv" || die "init.sql 沒有 operators 字典？"
NOBJ=$(wc -l < "$TMP/expect.tsv" | tr -d ' ')
DICTS=$(awk -F'\t' '$1 == "DICTIONARY" { printf "%s\x27%s\x27", (n++ ? "," : ""), $2 }' "$TMP/expect.tsv")
printf '  %s 張表、%s 個 MV、%s 個字典；另有 signoz_index_v3 的 storage_policy＋TTL（3 天轉 S3、30 天刪）\n' \
  "$(grep -c '^TABLE' "$TMP/expect.tsv")" "$(grep -c '^MATERIALIZED' "$TMP/expect.tsv")" "$(grep -c '^DICTIONARY' "$TMP/expect.tsv")"
sed 's/^/    /' "$TMP/expect.tsv"

if [[ ${VERIFY_ONLY:-} != yes ]]; then
  echo "=== 2. 前置檢查（唯讀，兩顆都查）"
  names=$(cut -f2 "$TMP/expect.tsv" | sed "s/.*/'&'/" | paste -sd, -)
  for p in "${PODS[@]}"; do
    qv n "$p" "SELECT count() FROM system.tables WHERE database = 'signoz_traces' AND name = 'signoz_index_v3'"
    [[ $n == 1 ]] || die "${p} 沒有 signoz_traces.signoz_index_v3（migrator 跑完了嗎？）"
    qv n "$p" "SELECT count() FROM system.storage_policies WHERE policy_name = 'tiered' AND volume_name = 's3'"
    [[ $n == 1 ]] || die "${p} 沒有 storage policy tiered（含 volume s3）"
    qv pol "$p" "SELECT storage_policy FROM system.tables WHERE database = 'signoz_traces' AND name = 'signoz_index_v3'"
    qv have "$p" "SELECT count() FROM system.tables WHERE database = 'signoz_traces' AND name IN (${names})"
    qv src "$p" "SELECT source FROM system.dictionaries WHERE database = 'signoz_traces' AND name = 'operators'"
    [[ -z $src || $src == "$DAL_URL" ]] || die "${p} 已有 operators 字典，但來源是 ${src}（不是 ${DAL_URL}；IF NOT EXISTS 不會改它，要先 DROP DICTIONARY signoz_traces.operators ON CLUSTER 'cluster'）"
    echo "  ✅ ${p}：signoz_index_v3 存在（目前 storage_policy=${pol:-?}）、tiered 有 s3 volume、已有本腳本的物件 ${have}/${NOBJ}"
  done

  if [[ ${CONFIRM:-} != yes ]]; then echo; echo "（沒有 CONFIRM=yes：只檢查、不執行。確認後加 CONFIRM=yes 重跑）"; exit 0; fi

  echo "=== 3. 執行 init.sql（${PODS[0]}，ON CLUSTER）"
  "${K[@]}" exec -i "${PODS[0]}" -c "$C" -- clickhouse-client --multiquery < "$TMP/init.sql" \
    || die "init.sql 執行失敗（上面是 ClickHouse 的錯誤；每句都可重跑，修好原因後整份重跑）"
  echo "  完成"
fi

echo "=== 4. 驗證（兩顆逐一）"
bad=0
fail() { echo "  ❌ $*"; pbad=1; bad=1; }
for p in "${PODS[@]}"; do
  pbad=0
  # 字典馬上載入一次：不等第一次查詢才載，DAL 連不到現在就會看到（錯誤全文由 q 印出）
  while IFS=$'\t' read -r kind name _; do
    [[ $kind == DICTIONARY ]] || continue
    q "$p" "SYSTEM RELOAD DICTIONARY signoz_traces.${name}" > /dev/null || fail "${p} 字典 ${name} 載入失敗（原因見上）"
  done < "$TMP/expect.tsv"
  # 每個物件：存在且引擎與 init.sql 相同
  q "$p" "SELECT name, engine FROM system.tables WHERE database = 'signoz_traces' FORMAT TSVRaw" > "$TMP/tables.tsv" || { fail "${p} 讀 system.tables 失敗"; continue; }
  while IFS=$'\t' read -r kind name eng; do
    got=$(awk -F'\t' -v n="$name" '$1 == n { print $2 }' "$TMP/tables.tsv")
    [[ -n $got ]] || { fail "${p} 缺 ${kind} ${name}"; continue; }
    [[ $got == "$eng" ]] || fail "${p} ${name} 的引擎是 ${got}，應為 ${eng}（同名物件已存在、IF NOT EXISTS 不會改：需人工處理）"
  done < "$TMP/expect.tsv"
  # 字典：只看 init.sql 建的那幾個，每個都要有一列
  q "$p" "SELECT name, status, element_count, source, last_exception FROM system.dictionaries WHERE database = 'signoz_traces' AND name IN (${DICTS}) ORDER BY name FORMAT JSONEachRow" > "$TMP/dict.json" || { fail "${p} 讀 system.dictionaries 失敗"; continue; }
  ruby -rjson -e '
    rows = File.readlines(ARGV[0]).map { |l| JSON.parse(l) }.to_h { |r| [r["name"], r] }
    want, url = ARGV[1].split(","), ARGV[2]; bad = false
    want.each do |n|
      r = rows[n] or (puts "BAD\t字典 #{n} 不存在"; bad = true; next)
      if r["status"] != "LOADED" then puts "BAD\t字典 #{n} 狀態 #{r["status"]}：#{r["last_exception"].to_s.gsub(/\s+/, " ")}"; bad = true; next end
      if n == "operators"
        (puts "BAD\toperators 的來源是 #{r["source"]}，不是 #{url}（IF NOT EXISTS 不會改：DROP DICTIONARY signoz_traces.operators ON CLUSTER \x27cluster\x27 後重跑）"; bad = true) if r["source"] != url
        (puts "BAD\toperators 載入 0 筆（DAL 回空？）"; bad = true) if r["element_count"].to_i <= 0
      end
      puts "OK\t字典 #{n} #{r["status"]}，#{r["element_count"]} 筆"
    end
    exit(bad ? 1 : 0)' "$TMP/dict.json" "$(tr -d "'" <<< "$DICTS")" "$DAL_URL" > "$TMP/dict.out" || pbad=1
  while IFS=$'\t' read -r st msg; do
    if [[ $st == OK ]]; then echo "  ${p}：${msg}"; else fail "${p} ${msg}"; fi
  done < "$TMP/dict.out"
  ((pbad == 0)) || bad=1
  # signoz_index_v3：tiered＋TTL 整組相同。另一顆的 ALTER 經 replication 非同步套用，最多等 60 秒
  rm -f "$TMP/idx.out"; ok=0
  for i in $(seq 1 12); do
    q "$p" "SELECT storage_policy, create_table_query FROM system.tables WHERE database = 'signoz_traces' AND name = 'signoz_index_v3' FORMAT JSONEachRow" > "$TMP/idx.json" || break
    if ruby -rjson -e 'r = JSON.parse(File.read(ARGV[0])); ttl = r["create_table_query"][/\bTTL\s+(.*?)\s*(?:\bSETTINGS\b|\z)/m, 1].to_s.gsub(/\s+/, " ")
        puts "storage_policy=#{r["storage_policy"]}；TTL=#{ttl}"; exit(r["storage_policy"] == "tiered" && ttl == ARGV[1] ? 0 : 1)' "$TMP/idx.json" "$WANT_TTL" > "$TMP/idx.out"; then ok=1; break; fi
    sleep 5
  done
  ((ok)) || fail "${p} signoz_index_v3 不是 tiered＋「3 天轉 s3、30 天刪」：$(cat "$TMP/idx.out" 2>/dev/null || echo 讀取失敗)"
  ((pbad)) || echo "  ✅ ${p}：${NOBJ} 個物件都在且引擎正確、字典已載入、signoz_index_v3 為 tiered＋TTL 正確"
done
((bad == 0)) || die "驗證沒過（見上）"
echo "完成。"
