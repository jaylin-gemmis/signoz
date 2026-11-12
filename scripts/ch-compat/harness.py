#!/usr/bin/env python3
"""ClickHouse 升版相容性測試（由 run.sh 呼叫）。三個本機容器建同樣 schema、灌同樣資料後比對查詢結果：
  A = 舊版（線上現況）   B = 新版 + compatibility 釘在舊版   C = 新版不釘
比對項目：dashboard 手寫 SQL（全選／單選兩種變數情境）、SigNoz 實際送出的查詢形狀、BI 匯出查詢與 Parquet 檔、MV 目標表。
降版測試：B／C 用新版重寫 part 後停機，同一份資料改用舊版啟動，看 part 能不能讀、結果是否與 A 相同。
素材由 export.sh 產生，放在 $CH_COMPAT_DATA（預設 ~/ch-compat-data）；dashboard JSON 放 $CH_COMPAT_DATA/dash/*.json，
需要 v1 格式的 dashboard JSON（widgets[].query.clickhouse_sql、variables）：例如 signoz/dashboards/backup-before-0135-*/<uuid>.json（升 0.135 前的備份）。SigNoz 0.135 起 dashboard 改為 v2（Perses），harness 尚未支援 v2，下次要用前先補。
安全：容器以 --network none 啟動（run.sh），只透過 docker exec 連線，而且只連帶本工具 label 的容器；
重放的 SQL 來自線上 query_log（入侵期間也在內），網路隔離是主要防線，NETWORK_FN 過濾是第二道。
任何差異、缺素材或步驟失敗都以非 0 結束。
已知限制（2026-11-11 Codex 第二輪 review，下次升版前再修）：
  - 時間平移是改寫所有像 epoch 的數字，可能誤改 duration 等非時間條件（例如 1800000000 ns）
  - 結果先排序再比，抓不到 ORDER BY 的排序回歸；quantile 容忍只認欄名（quantile／median／pNN），別名叫 value 的會誤報
  - 重放沒帶 query_log 的 current_database；SQL 自帶 FORMAT 會蓋掉 TSVWithNamesAndTypes
  - is_unsafe 不辨識字串內的 --，schema 不擋 SETTINGS disk = disk(...)（網路隔離仍是主要防線）
  - Decimal 走浮點容忍；三邊同錯的查詢只列出、不算失敗；沒有 TO 子句的 MV 不在 MV 比對內
  - 降版快照沒有 SigNoz 重放查詢；降版測試是新版從頭建表（線上路徑 25.5 建表 → 新版接手 → 退回，2026-11-11 另外手動驗過）"""
import calendar, glob, json, math, os, re, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))
DATA = os.environ.get("CH_COMPAT_DATA", os.path.expanduser("~/ch-compat-data"))
CONTAINER = {"A": "chc-A", "B": "chc-B", "C": "chc-C", "B_down": "chc-B-down", "C_down": "chc-C-down"}
QUANTILE_MAX_REL = 0.05   # quantile 是抽樣近似（reservoir），多執行緒合併順序不同結果就不同；超過 5% 視為真差異
# 第二道防線：會連外或讀寫檔案的 table function／engine（比對前先拿掉註解與識別字引號）
NETWORK_FN = re.compile(r"(?i)\b((url|s3|hdfs|file|azureBlobStorage|gcs|oss|cosn?|iceberg\w*|deltaLake\w*|hudi|paimon\w*)(Cluster)?|"
                        r"remote|remoteSecure|cluster|clusterAllReplicas|mysql|postgresql|mongodb|redis|executable|executablePool|"
                        r"kafka|rabbitmq|nats|jdbc|odbc|sqlite|arrowFlight|ytsaurus|MaterializedPostgreSQL|MaterializedMySQL)\s*\(")


def strip_comments(s):
    s = re.sub(r"/\*.*?\*/", " ", s, flags=re.S)
    s = re.sub(r"(--|#)[^\n]*", " ", s)
    return re.sub(r"[`\"]", "", s)

def is_unsafe(sql):
    return bool(NETWORK_FN.search(strip_comments(sql)))


def window():
    p = dict(l.rstrip("\n").split("\t", 1) for l in open(f"{DATA}/PARAMS.tsv"))
    s = calendar.timegm(time.strptime(p["from"], "%Y-%m-%d %H:%M:%S"))  # export 端 ClickHouse 時區是 UTC
    return s, s + int(p["hours"]) * 3600

WIN_S, WIN_E = window()


def q(env, sql, settings=None, timeout=600, fmt="TSV"):
    """docker exec 進容器用 clickhouse-client 跑（容器沒有網路，也沒有對外 port）。回傳 (成功, stdout 或錯誤訊息)"""
    args = ["docker", "exec", "-i", CONTAINER[env], "clickhouse-client", "--max_execution_time", "300", "--format", fmt]
    for k, v in (settings or {}).items():
        args += [f"--{k}", str(v)]
    try:
        p = subprocess.run(args, input=sql.encode(), capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return False, "Code: -1. 逾時"
    if p.returncode != 0:
        return False, p.stderr.decode("utf-8", "replace") or f"Code: -1. exit {p.returncode}"
    return True, p.stdout.decode("utf-8", "replace")


def must(env, sql, **kw):
    ok, out = q(env, sql, **kw)
    if not ok: sys.exit(f"[{env}] 失敗：{out[:300]}\n  SQL：{sql[:200]}")
    return out


def check_owned(envs):
    for env in envs:
        p = subprocess.run(["docker", "inspect", "-f", '{{index .Config.Labels "chc.tool"}}|{{.State.Running}}|{{.HostConfig.NetworkMode}}',
                            CONTAINER[env]], capture_output=True, text=True)
        if p.stdout.strip() != "ch-compat|true|none":
            sys.exit(f"{CONTAINER[env]} 不是本工具起的隔離容器或沒在跑（{p.stdout.strip() or p.stderr.strip()}），拒絕操作")


# ---------- 建 schema、灌資料 ----------
def transform(r):
    s = r["create_table_query"]
    s = re.sub(r"\bON CLUSTER\s+\S+", "", s)
    s = re.sub(r"Replicated(\w*)MergeTree\('[^']*',\s*'[^']*'(?:,\s*)?", r"\1MergeTree(", s)
    # TTL（含搬冷層）整段拿掉：本機沒有 s3 volume，也避免 TTL 合併造成三邊差異
    s = re.sub(r"\sTTL\s.*?(?=\sSETTINGS\s|$)", "", s)
    s = re.sub(r",?\s*storage_policy\s*=\s*'[^']*'", "", s)
    s = re.sub(r"SETTINGS\s*,", "SETTINGS", s)
    s = re.sub(r"SETTINGS\s*$", "", s)
    if r["engine"] == "Dictionary":
        if "SOURCE(HTTP" in s:   # 本機連不到外部 API：改讀匯出的字典內容
            s = re.sub(r"SOURCE\(HTTP\(.*?\)\)", f"SOURCE(CLICKHOUSE(TABLE '{r['name']}_src' DB '{r['database']}'))", s, flags=re.S)
        m = re.search(r"SOURCE\((\w+)\((.*?)\)\)", s, re.S)
        host = re.search(r"\bHOST\s+'([^']*)'", m.group(2)) if m else None
        if not m or m.group(1) != "CLICKHOUSE" or (host and host.group(1) not in ("localhost", "127.0.0.1")):
            raise ValueError("字典來源不是本機 ClickHouse")
    elif r["engine"] not in ("Distributed", "MaterializedView", "View") and not r["engine"].endswith("MergeTree"):
        raise ValueError(f"engine {r['engine']} 不在允許清單")
    if is_unsafe(re.sub(r"ENGINE = Distributed\('cluster'", "", s)):
        raise ValueError("含外連函式")
    return s.replace("PASSWORD '[HIDDEN]'", "PASSWORD ''")


def setup():
    check_owned("ABC")
    rows = [json.loads(l) for l in open(f"{DATA}/schema.jsonl")]
    rows.sort(key=lambda r: {"Distributed": 1, "Dictionary": 2, "MaterializedView": 3, "View": 4}.get(r["engine"], 0))
    fail = False
    for env in "ABC":
        for db in sorted({r["database"] for r in rows}):
            must(env, f"DROP DATABASE IF EXISTS {db} SYNC"); must(env, f"CREATE DATABASE {db}")
        must(env, "CREATE TABLE signoz_traces.operators_src (operator_id String, operator_name String) ENGINE = MergeTree ORDER BY operator_id")
        must(env, "INSERT INTO signoz_traces.operators_src SELECT * FROM file('compat/operators.native', 'Native')")
        bad = 0
        for r in rows:
            try:
                sql = transform(r)
            except ValueError as e:
                bad += 1; print(f"  [{env}] 拒絕建立 {r['database']}.{r['name']}：{e}"); continue
            ok, out = q(env, sql)
            if not ok: bad += 1; print(f"  [{env}] 建立失敗 {r['database']}.{r['name']}：{out[:200]}")
        t0 = time.time()
        st = {"max_insert_threads": 1, "max_threads": 1, "max_block_size": 65536, "min_insert_block_size_rows": 65536}  # 三邊 MV 觸發的切塊一致
        for f, t in (("traces.native.gz", "signoz_traces.signoz_index_v3"), ("logs.native.gz", "signoz_logs.logs_v2")):
            ok, out = q(env, f"INSERT INTO {t} SELECT * FROM file('compat/{f}', 'Native')", st, timeout=1800)
            if not ok: bad += 1; print(f"  [{env}] 灌 {t} 失敗：{out[:300]}")
        # resource 表是 collector 直接寫的（不是 MV）：從抽樣資料推回來，SigNoz builder 查詢靠它篩 fingerprint
        for rt, src in (("signoz_traces.traces_v3_resource", "signoz_traces.signoz_index_v3"), ("signoz_logs.logs_v2_resource", "signoz_logs.logs_v2")):
            ok, out = q(env, f"INSERT INTO {rt} (labels, fingerprint, seen_at_ts_bucket_start) SELECT toJSONString(any(resources_string)), "
                             f"resource_fingerprint, ts_bucket_start FROM {src} GROUP BY resource_fingerprint, ts_bucket_start")
            if not ok: bad += 1; print(f"  [{env}] 推 {rt} 失敗：{out[:300]}")
        # DEFAULT now() 的欄位記的是灌資料當下的時間，三邊必然不同：統一改成時段終點
        cols = must(env, "SELECT database || '.' || table, name FROM system.columns WHERE database LIKE 'signoz_%' AND default_kind = 'DEFAULT' "
                         "AND match(default_expression, '^now(64)?\\\\(') AND (database, table) IN (SELECT database, name FROM system.tables WHERE engine LIKE '%MergeTree')")
        for line in cols.strip().splitlines():
            t, c = line.split("\t")
            ok, out = q(env, f"ALTER TABLE {t} UPDATE {c} = toDateTime({WIN_E}) WHERE 1", {"mutations_sync": 2})
            if not ok: bad += 1; print(f"  [{env}] 統一 {t}.{c} 失敗：{out[:200]}")
        n = must(env, "SELECT (SELECT count() FROM signoz_traces.signoz_index_v3), (SELECT count() FROM signoz_logs.logs_v2)").split()
        if len(n) != 2 or "0" in n: bad += 1; print(f"  [{env}] traces／logs 筆數異常：{n}")
        print(f"[{env}] 物件 {len(rows)}，失敗 {bad}，traces／logs {'／'.join(n)}，灌資料 {time.time() - t0:.0f}s")
        fail |= bad > 0
    if fail: sys.exit(1)


# ---------- 比對 ----------
FLOAT_TYPE = re.compile(r"Float(32|64)|Decimal")
QUANTILE_NAME = re.compile(r"(?i)quantile|median|(^|[^a-z0-9])p\d{2,3}([^0-9]|$)")

def parse(text):
    """TSVWithNamesAndTypes → (欄名, 型別, 排序後的列)。只去掉協定最後的換行，空字串列不會被當成沒資料"""
    lines = text[:-1].split("\n") if text.endswith("\n") else text.split("\n")
    if len(lines) < 2: return None
    return lines[0].split("\t"), lines[1].split("\t"), sorted(lines[2:])

def is_float(x):
    try: float(x); return True
    except ValueError: return False

def compare(a, b):
    """回傳 (判定, 說明)。same／float：視為相同；quantile：只在 quantile 欄位、相對誤差 ≤ 上限；其他都是差異"""
    pa, pb = parse(a), parse(b)
    if pa is None or pb is None: return ("same", "") if a == b else ("diff", "輸出格式無法解析")
    (na, ta, ra), (nb, tb, rb) = pa, pb
    if (na, ta) != (nb, tb):
        return "type", f"欄名／型別不同：{list(zip(na, ta))[:6]} vs {list(zip(nb, tb))[:6]}"
    if ra == rb: return "same", ""
    if len(ra) != len(rb): return "diff", f"列數 {len(ra)} vs {len(rb)}"
    verdict, worst = "float", 0.0
    for la, lb in zip(ra, rb):
        ca, cb = la.split("\t"), lb.split("\t")
        if len(ca) != len(cb): return "diff", "欄數不同"
        for i, (x, y) in enumerate(zip(ca, cb)):
            if x == y: continue
            # 只有浮點欄位容忍尾數誤差；整數（計數、奈秒時間戳）一律逐字比
            if i < len(ta) and FLOAT_TYPE.search(ta[i]) and is_float(x) and is_float(y):
                fx, fy = float(x), float(y)
                if math.isclose(fx, fy, rel_tol=1e-9, abs_tol=1e-12): continue
                rel = abs(fx - fy) / max(abs(fx), abs(fy))
                if QUANTILE_NAME.search(na[i]) and rel <= QUANTILE_MAX_REL:
                    verdict, worst = "quantile", max(worst, rel); continue
                return "num", f"欄位 {na[i]}：{x} vs {y}（相對誤差 {rel:.2%}）"
            return "diff", f"欄位 {na[i] if i < len(na) else i}：{x[:80]!r} vs {y[:80]!r}"
    return verdict, f"quantile 最大相對誤差 {worst:.2%}" if verdict == "quantile" else ""

def err_code(t):
    m = re.search(r"Code: (-?\d+)", t)
    return m.group(1) if m else "?"


def render(sql, values):
    return re.sub(r"\{\{\s*\.(\w+)\s*\}\}", lambda m: values.get(m.group(1), m.group(0)), sql)

def fmt_list(vals):
    return "[" + ",".join("'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'" for v in vals) + "]"


def dashboard_cases(quiet=False):
    files = sorted(glob.glob(f"{DATA}/dash/*.json"))
    if not files: sys.exit(f"{DATA}/dash/ 沒有 dashboard JSON（要 v1 格式，例如 signoz/dashboards/backup-before-0135-*/ 裡的備份）")
    top = {}
    for var, sql in {
        "Operator_id": "SELECT dictGet('signoz_traces.operators','operator_name', tuple(operator_id)) AS n FROM signoz_traces.session_funnel_5m WHERE operator_id != '' GROUP BY n ORDER BY count() DESC, n LIMIT 1",
        "Game": "SELECT service_name FROM signoz_traces.session_funnel_5m GROUP BY service_name ORDER BY count() DESC, service_name LIMIT 1",
        "Country": "SELECT country_iso_code FROM signoz_traces.session_funnel_5m WHERE country_iso_code != '' GROUP BY country_iso_code ORDER BY count() DESC, country_iso_code LIMIT 1",
        "Region_Name": "SELECT region_name FROM signoz_traces.session_funnel_5m WHERE region_name != '' GROUP BY region_name ORDER BY count() DESC, region_name LIMIT 1",
    }.items():
        top[var] = must("A", sql).strip()
        if not top[var]: sys.exit(f"單選情境取不到 {var} 的值（樣本裡沒有資料？）")
    base = {"start_datetime": f"toDateTime({WIN_S})", "end_datetime": f"toDateTime({WIN_E})",
            "start_timestamp": str(WIN_S), "end_timestamp": str(WIN_E),
            "start_timestamp_ms": str(WIN_S * 1000), "end_timestamp_ms": str(WIN_E * 1000),
            "start_timestamp_nano": str(WIN_S * 10**9), "end_timestamp_nano": str(WIN_E * 10**9)}
    # 全選：SigNoz 對 allSelected 的變數送 '__all__'；單選：各取樣本裡最多的值
    s_all = dict(base, Operator_id="'__all__'", Game="'__all__'", Country="'__all__'", Region_Name="'__all__'", Region="'__all__'",
                 Environment=fmt_list(["dev", "stage", "uat", "prod", "canary"]))
    s_one = dict(base, Operator_id=fmt_list([top["Operator_id"]]), Game=fmt_list([top["Game"]]), Country=fmt_list([top["Country"]]),
                 Region_Name=fmt_list([top["Region_Name"]]), Region=fmt_list([top["Region_Name"]]), Environment=fmt_list(["prod"]))
    if not quiet: print("  單選情境的值：", top)
    cases = []
    def add(label, sql):
        left = re.findall(r"\{\{[^}]*\}\}", sql)
        if left: sys.exit(f"{label}：有沒代入的模板變數 {left[:3]}，請在 dashboard_cases 補上")
        if is_unsafe(sql): sys.exit(f"{label}：dashboard SQL 含外連函式，dashboard 可能被竄改過，先人工檢查")
        cases.append((f"{len(cases):03d} {label}", sql, None))
    for f in files:
        d = json.load(open(f))
        for w in d.get("widgets", []):
            for i, c in enumerate(w.get("query", {}).get("clickhouse_sql") or []):
                if not c.get("query", "").strip(): continue
                for tag, vals in (("全選", s_all), ("單選", s_one)):
                    add(f"{d.get('title', '')[:18]}｜{w.get('title', '')[:28]}#{i}｜{tag}", render(c["query"], vals))
        for v in (d.get("variables") or {}).values():
            if v.get("type") == "QUERY" and v.get("queryValue"):
                add(f"{d.get('title', '')[:18]}｜變數 {v.get('name')}", render(v["queryValue"], s_all))
    return cases


EPOCH_PATS = [(r"(?<!\d)(1[7-9]\d{17})(?!\d)", 10**9), (r"(?<!\d)(1[7-9]\d{11})(?!\d)", 1000), (r"(?<!\d)(1[7-9]\d{8})(?!\d)", 1)]
DATETIME_STR = r"'(20\d\d-\d\d-\d\d \d\d:\d\d:\d\d)'"

def shift_epochs(s):
    """查詢裡的絕對時間整體平移到抽樣時段。對齊基準用毫秒／奈秒值（timestamp 的下界）：
    秒級的通常是 ts_bucket_start，比 timestamp 下界早 1800 秒，拿它對齊會把查詢窗往後推。日期字串一起平移。"""
    fine = [int(x) // unit for p, unit in EPOCH_PATS[:2] for x in re.findall(p, s)]
    coarse = [int(x) for x in re.findall(EPOCH_PATS[2][0], s)] + \
             [calendar.timegm(time.strptime(x, "%Y-%m-%d %H:%M:%S")) for x in re.findall(DATETIME_STR, s)]
    base = min(fine) if fine else min(coarse) if coarse else None
    if base is None: return s
    delta = WIN_S - base
    for p, unit in EPOCH_PATS:
        s = re.sub(p, lambda m: str(int(m.group(1)) + delta * unit), s)
    return re.sub(DATETIME_STR, lambda m: "'" + time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(
        calendar.timegm(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")) + delta)) + "'", s)


def signoz_cases():
    out = must("A", "SELECT sql FROM file('compat/queries.native.gz', 'Native') FORMAT JSONEachRow")
    cases, skipped = [], 0
    for line in out.splitlines():
        s = json.loads(line)["sql"]
        if is_unsafe(s) or re.search(r"(?i)step1", s): skipped += 1; continue
        head = re.sub(r"\s+", " ", s)[:60]
        cases.append((f"{len(cases):03d} SigNoz｜{head}", shift_epochs(s), None))
    if not cases: sys.exit("queries.native.gz 沒有可重放的查詢")
    if skipped: print(f"  略過 {skipped} 條含外連函式或 funnel 形狀的查詢")
    return cases


def bi_columns():
    cfg = open(os.path.join(REPO, "bi-export-chart", "templates", "configmap.yaml")).read()
    return re.search(r'SELECT_COLUMNS="(.*?)"\n', cfg, re.S).group(1)

# 與 bi-export-chart 的 clickhouse-client 參數相同
BI_SETTINGS = {"prefer_column_name_to_alias": 1, "output_format_parquet_compression_method": "zstd",
               "output_format_parquet_string_as_string": 1, "output_format_parquet_compliant_nested_types": 1,
               "output_format_json_quote_64bit_integers": 0}

def bi_where(seconds):
    return (f"ts_bucket_start >= {WIN_S} - 1800 AND ts_bucket_start < {WIN_S + seconds} "
            f"AND timestamp >= toDateTime64({WIN_S}, 9) AND timestamp < toDateTime64({WIN_S + seconds}, 9)")

def bi_cases():
    sel = f"SELECT {bi_columns()} FROM signoz_traces.signoz_index_v3 WHERE {bi_where(3600)} ORDER BY timestamp, span_id"
    return [("BI 匯出｜一小時內容（逐列）", sel, BI_SETTINGS)]


def mv_cases():
    """MV 目標表（從 schema 的 TO 子句解析）：FINAL 後把 Aggregate 欄位 Merge、依其他欄位分組，比聚合結果而不是 part 切法"""
    targets = set()
    for l in open(f"{DATA}/schema.jsonl"):
        r = json.loads(l)
        m = re.search(r"\bTO\s+(\w+\.\w+)", r["create_table_query"]) if r["engine"] == "MaterializedView" else None
        if m: targets.add(m.group(1))
    cases = []
    for t in sorted(targets):
        db, name = t.split(".")
        cols = must("A", f"SELECT name, type FROM system.columns WHERE database = '{db}' AND table = '{name}' ORDER BY position")
        sel, keys = [], []
        for line in cols.strip().split("\n"):
            n, ty = line.split("\t", 1)
            # AggregateFunction(quantiles(0.5, 0.9), Float64) → quantilesMerge(0.5, 0.9)(col)：帶參數的函式要把參數帶上
            m = re.match(r"(Simple)?AggregateFunction\((\w+)(\([^()]*\))?", ty)
            if m:
                fn = f"{m.group(2)}({n})" if m.group(1) else f"{m.group(2)}Merge{m.group(3) or ''}({n})"
                sel.append(f"{fn} AS `{n}`")
            else:
                keys.append(n); sel.append(n)
        group = f" GROUP BY {', '.join(keys)}" if keys and len(keys) < len(sel) else ""
        cases.append((f"MV 目標表｜{t}", f"SELECT {', '.join(sel)} FROM {t} FINAL{group}", None))
    return cases


def count_cases():
    tabs = must("A", "SELECT database || '.' || name FROM system.tables WHERE database LIKE 'signoz_%' AND engine LIKE '%MergeTree' ORDER BY 1").split()
    return [(f"筆數｜{t}", f"SELECT count() FROM {t}", None) for t in tabs]


def parquet_check():
    """三邊各自寫一份 BI Parquet，全部交給 A 讀：比 footer metadata（欄名、型別、definition level、壓縮）與內容。
    不用各自的 DESCRIBE：新版的 schema 推斷預設不同（schema_inference_make_columns_nullable），會誤報。回傳是否通過。"""
    f = f"bi_check_{int(time.time())}.parquet"
    res, made = {}, []
    try:
        for env in "ABC":
            made.append((env, f))
            ok, out = q(env, f"INSERT INTO FUNCTION file('{f}', 'Parquet') SELECT {bi_columns()} FROM signoz_traces.signoz_index_v3 WHERE {bi_where(600)}",
                        dict(BI_SETTINGS, engine_file_truncate_on_insert=1))
            if not ok: res[env] = f"寫入失敗：{out[:200]}"; continue
            dst = f"from_{env}_{f}"
            made.append(("A", dst))
            cp = subprocess.run(f"docker exec {CONTAINER[env]} cat /var/lib/clickhouse/user_files/{f} | "
                                f"docker exec -i {CONTAINER['A']} sh -c 'cat > /var/lib/clickhouse/user_files/{dst}'", shell=True)
            if cp.returncode: res[env] = "複製失敗"; continue
            ok1, meta = q("A", f"SELECT num_rows, arrayStringConcat(arrayMap(x -> concat(x.name, ':', x.physical_type, ':', x.logical_type, ':', "
                               f"toString(x.max_definition_level), ':', x.compression), columns), ' | ') FROM file('{dst}', ParquetMetadata)")
            # 多重集合摘要：sum 保留重複次數（XOR 會讓成對的重複列互相抵銷）
            ok2, h = q("A", f"SELECT count(), sum(cityHash64(*)), sum(sipHash64(*)) FROM file('{dst}', Parquet)")
            res[env] = (meta.strip(), h.strip()) if ok1 and ok2 else f"讀取失敗：{(meta if not ok1 else h)[:200]}"
    finally:   # 檔案內容是真實資料：成功失敗都刪
        for env, path in made:
            subprocess.run(["docker", "exec", CONTAINER[env], "rm", "-f", f"/var/lib/clickhouse/user_files/{path}"], capture_output=True)
    passed = isinstance(res.get("A"), tuple)
    if not passed: print(f"  A：{res.get('A')}")
    for env in "BC":
        if not isinstance(res.get(env), tuple) or not isinstance(res.get("A"), tuple):
            print(f"  {env}：{res.get(env)}"); passed = False; continue
        same_meta, same_data = res[env][0] == res["A"][0], res[env][1] == res["A"][1]
        print(f"  {env} vs A：metadata {'相同' if same_meta else '不同'}，內容 {'相同' if same_data else '不同'}（筆數與摘要 {res[env][1]}）")
        if not same_meta:
            for x, y in zip(res["A"][0].split(" | "), res[env][0].split(" | ")):
                if x != y: print(f"    A {x}\n    {env} {y}")
        passed &= same_meta and same_data
    return passed


def run():
    check_owned("ABC")
    sets = [("dashboard 手寫 SQL", dashboard_cases()), ("SigNoz 實際查詢形狀", signoz_cases()),
            ("BI 匯出查詢", bi_cases()), ("MV 目標表聚合結果", mv_cases())]
    report, both_err = [], []
    for name, cases in sets:
        stats = {}
        for label, sql, st in cases:
            res = {env: q(env, sql, st, fmt="TSVWithNamesAndTypes") for env in "ABC"}
            okA = res["A"][0]
            for other in "BC":
                okX, detail = res[other][0], ""
                if okA and okX:
                    v, detail = compare(res["A"][1], res[other][1])
                elif not okA and not okX:
                    v = "both-error-" + ("same" if err_code(res["A"][1]) == err_code(res[other][1]) else "diff")
                else:
                    v = "only-old-ok" if okA else "only-new-ok"
                stats.setdefault((other, v), []).append(label)
                if v == "both-error-same":
                    both_err.append((other, err_code(res["A"][1]), label, (res["A"][1].strip().splitlines() or [""])[0][:150]))
                elif v not in ("same", "float"):
                    report.append((name, other, v, label, detail, res["A"][1], res[other][1]))
            ra = parse(res["A"][1]) if okA else None
            stats.setdefault(("A", "error" if not okA else "rows>0" if ra and ra[2] else "rows=0"), []).append(label)
        print(f"\n=== {name}：{len(cases)} 條")
        for k in sorted(stats): print(f"  {k[0]} {k[1]:16} {len(stats[k])}")
    print("\n=== 三邊報同樣錯誤（不算失敗，但要確認是測試環境的限制而不是漏測）")
    for other, code, label, msg in both_err:
        if other == "B": print(f"  Code {code}｜{label[:70]}｜{msg}")
    accepted = [r for r in report if r[2] == "quantile"]
    real = [r for r in report if r[2] != "quantile"]
    print(f"\n=== quantile 抽樣誤差（≤ {QUANTILE_MAX_REL:.0%}，視為相同）：{len(accepted)} 條")
    for name, other, v, label, detail, a, b in accepted: print(f"  [{other}] {label}｜{detail}")
    print(f"\n=== 差異：{len(real)} 條")
    for name, other, v, label, detail, a, b in real:
        print(f"--- [{other}] {v}｜{name}｜{label}｜{detail}\n    A: {a[:220]!r}\n    {other}: {b[:220]!r}")
    print("\n=== BI Parquet（同一個 reader 讀三邊寫出的檔）")
    pq = parquet_check()
    if real or not pq:
        sys.exit(f"\n結果：有差異（查詢 {len(real)} 條，Parquet {'通過' if pq else '不通過'}）")
    print("\n結果：全部相同")


# ---------- 降版 ----------
def rewrite(env):
    """OPTIMIZE FINAL 讓這個版本把所有 part 再合併重寫一遍（B／C 的 part 本來就全是新版寫的，這步多驗合併路徑）"""
    check_owned([env])
    tabs = must(env, "SELECT database || '.' || name FROM system.tables WHERE database LIKE 'signoz_%' AND engine LIKE '%MergeTree' AND total_rows > 0").split()
    if not tabs: sys.exit(f"[{env}] 沒有可重寫的表")
    for t in tabs:
        must(env, f"OPTIMIZE TABLE {t} FINAL", timeout=1800)
    n = must(env, "SELECT count() FROM system.parts WHERE active AND database LIKE 'signoz_%'").strip()
    print(f"[{env}] 重寫完成：{len(tabs)} 張表，active parts {n}")


def snap(env, path):
    check_owned([env])
    cases = dashboard_cases(quiet=True) + bi_cases() + mv_cases() + count_cases()
    out = {label: q(env, sql, st, fmt="TSVWithNamesAndTypes") for label, sql, st in cases}
    if len(out) != len(cases): sys.exit("快照標籤重複")
    with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as fh: json.dump(out, fh)
    print(f"[{env}] 快照 {len(out)} 條（成功 {sum(1 for v in out.values() if v[0])}）")


def cmp(p1, p2):
    a, b = json.load(open(p1)), json.load(open(p2))
    bad = 0
    for k, (oa, ta) in a.items():
        ob, tb = b.get(k, (None, ""))
        v = compare(ta, tb) if oa and ob else (("same", "") if oa == ob and err_code(ta) == err_code(tb) else ("diff", ""))
        if v[0] not in ("same", "float", "quantile"):
            bad += 1; print(f"  不同：{k}｜{v[1]}\n    前：{ta[:200]!r}\n    後：{tb[:200]!r}")
    print(f"  比對 {len(a)} 條，不同 {bad}")
    if bad: sys.exit(1)


def downgraded(env, strict="yes"):
    """降版後的 part 狀態。strict=yes 時有壞 part 就失敗（B_down）；C_down 是對照組，只報告"""
    check_owned([env])
    d = must(env, "SELECT count(), uniqExact(database || '.' || table) FROM system.detached_parts WHERE database LIKE 'signoz_%'").split()
    n = must(env, "SELECT (SELECT count() FROM signoz_traces.signoz_index_v3), (SELECT count() FROM signoz_logs.logs_v2)").split()
    print(f"  [{env}] 壞掉被移走的 part {d[0]} 個（{d[1]} 張表），traces／logs 剩 {'／'.join(n)}")
    if strict == "yes" and d[0] != "0": sys.exit(1)


if __name__ == "__main__":
    cmd, args = sys.argv[1], sys.argv[2:]
    {"setup": setup, "run": run, "rewrite": rewrite, "snap": snap, "cmp": cmp, "downgraded": downgraded}[cmd](*args)
