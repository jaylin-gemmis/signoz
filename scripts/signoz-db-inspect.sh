#!/usr/bin/env bash
# 本機唯讀檢查 SigNoz sqlite（scripts/signoz-db-pull.sh 拉下來的 signoz.db）。不碰叢集。
#   0.127 的 JWT 密鑰曾是空字串，攻擊者可偽造任何人的 token 打 API，所以 SigNoz 內部也可能被留東西：
#   1. 各表筆數與最後異動時間
#   2. SINCE 之後新增／修改的資料列（全表掃，自動找時間欄位）
#   3. 內容掃描：外部 SQL 函式、DDL、反鑑識設定、對外網址主機（告警規則／dashboard／通知管道／pipeline…）
#   4. trace_funnel 的 steps：SigNoz 會把 service/span 名稱直接拼進 SQL（pkg/modules/tracefunnel/clickhouse_queries.go:30），
#      存起來的 funnel 若含引號／括號／註解 = 每次有人打開就再執行一次的 SQL injection
#   5. 身分相關表全列（使用者、角色、API key、service account、登入 token、SSO 網域、邀請、公開 dashboard…）
# 欄位名含 password/hash/token/secret/key/salt 的值一律不印；JSON 大欄位（data/steps/config…）只印命中的片段。
# 用法：bash scripts/signoz-db-inspect.sh <signoz.db 所在資料夾>      SINCE=2026-11-01
set -u
DIR=${1:?用法：bash scripts/signoz-db-inspect.sh <資料夾（內含 signoz.db）>}
SINCE=${SINCE:-2026-11-01}
OUT=${OUT:-$DIR/inspect-$(date -u +%Y%m%dT%H%M%SZ).txt}
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
# 在暫存複本上開（讓 sqlite 套用 -wal），證據檔維持唯讀不動
cp "$DIR"/signoz.db* "$T/" && chmod 600 "$T"/* || exit 1
umask 077
MASK="$(cd "$(dirname "$0")" && pwd)/mask-secrets.pl"
python3 -I - "$T/signoz.db" "$SINCE" <<'PY' 2>&1 | perl "$MASK" | tee "$OUT"
import json, re, sqlite3, sys
from datetime import datetime, timezone

db, since = sys.argv[1], sys.argv[2]
con = sqlite3.connect(db)
con.row_factory = sqlite3.Row
SENS = re.compile(r"pass|hash|token|secret|(^|_)key$|api_?key|salt|private|credential|cert", re.I)
BIG = re.compile(r"^(data|steps|config|elements|definition|spec|value|query|filter|raw|body|condition|annotations|labels|payload)$", re.I)
TIMECOL = re.compile(r"(created|updated|inserted|modified|last_?observed|last_?used|expires?)(_?at|_?on|_?time)?$", re.I)
# 這些表的文字欄位含 SSO client secret、服務帳號金鑰、webhook 金鑰、SMTP 密碼：內容掃描只取主機，不印片段
HOST_ONLY = {"auth_domain", "org_domains", "org_domains_new", "notification_channel", "notification_channels",
             "alertmanager_config", "alertmanager_config_new", "cloud_integration", "cloud_integrations_accounts", "ingestion_keys"}

def rows_of(t):
    """有 rowid 的表帶 rowid；WITHOUT ROWID 的表退回一般 SELECT"""
    try:
        return con.execute(f'SELECT rowid AS _rid, * FROM "{t}"').fetchall()
    except sqlite3.OperationalError:
        return con.execute(f'SELECT NULL AS _rid, * FROM "{t}"').fetchall()
LONG = re.compile(r"[A-Za-z0-9+/=_-]{40,}")
EXT = re.compile(r"(?i)\b(url|s3|s3Cluster|urlCluster|remote|remoteSecure|mysql|postgresql|mongodb|redis|sqlite|file|hdfs|azureBlobStorage|executable|jdbc|odbc|input)\s*\(")
# 要是真的 SQL 語句才算（「create」「attach」這類單字在 authz 的 tuple/changelog 裡很常見）
DDL = re.compile(r"(?i)\b((CREATE|ALTER|DROP|ATTACH|DETACH|RENAME|EXCHANGE|TRUNCATE|UNDROP)\s+(OR\s+REPLACE\s+)?(TEMPORARY\s+)?(TABLE|DATABASE|VIEW|MATERIALIZED|LIVE|DICTIONARY|USER|ROLE|FUNCTION|SETTINGS|ROW|QUOTA|NAMED|WORKLOAD|RESOURCE)|GRANT\s+\w+.*\s+TO\s|REVOKE\s+\w+|SYSTEM\s+(RELOAD|DROP|FLUSH|STOP|START|SYNC|RESTART)|INSERT\s+INTO|INTO\s+OUTFILE|(BACKUP|RESTORE)\s+(TABLE|DATABASE|ALL))\b")
ANTI = re.compile(r"(?i)log_queries\s*=\s*0|send_logs_level|log_comment|max_execution_time\s*=\s*0")
HOST = re.compile(r"(?i)\b(?:https?|wss?|tcp|grpc)://(?:[^@/\s\"']*@)?([A-Za-z0-9.-]+(?::\d+)?)")

def mask(v, n=120):
    s = "" if v is None else str(v)
    s = LONG.sub("<long>", s.replace("\n", " "))
    return s if len(s) <= n else s[:n] + "…"

def ts(v):
    """把各種時間格式轉成 'YYYY-MM-DD HH:MM:SS' 以便比較；轉不了回傳 None"""
    if v is None or v == "": return None
    if isinstance(v, (int, float)) or (isinstance(v, str) and v.isdigit()):
        x = float(v)
        for div in (1e9, 1e6, 1e3, 1):
            if 1e9 <= x / div < 4e9:
                return datetime.fromtimestamp(x / div, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        return None
    s = str(v).replace("T", " ")
    return s[:19] if re.match(r"\d{4}-\d\d-\d\d", s) else None

def cols(t):
    return [r[1] for r in con.execute(f'PRAGMA table_info("{t}")')]

def safe_row(t, r, cs, skip_big=True):
    out = []
    for c in cs:
        if SENS.search(c): out.append(f"{c}=<不印>")
        elif skip_big and BIG.match(c): out.append(f"{c}=<{len(str(r[c] or ''))}B>")
        else: out.append(f"{c}={mask(r[c], 60)}")
    return "  ".join(out)

tables = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]

print(f"=== 1. 各表筆數與最後異動（{len(tables)} 張表）")
for t in tables:
    cs = cols(t); n = con.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0]
    tcs = [c for c in cs if TIMECOL.search(c)]
    last = max((ts(r[c]) or "" for r in con.execute(f'SELECT * FROM "{t}"') for c in tcs), default="") if n and tcs else ""
    flag = "<==" if last >= since else ""
    print(f"{flag:3} {t:36} rows={n:<6} last={last or '-'}")

print(f"\n=== 2. {since} 之後新增／修改的資料列")
for t in tables:
    cs = cols(t); tcs = [c for c in cs if TIMECOL.search(c) and not c.lower().startswith("expire")]
    if not tcs: continue
    hits = [r for r in con.execute(f'SELECT * FROM "{t}"') if any((ts(r[c]) or "") >= since for c in tcs)]
    if not hits: continue
    print(f"--- {t}：{len(hits)} 筆")
    for r in hits[:40]: print("    " + safe_row(t, r, cs))
    if len(hits) > 40: print(f"    …其餘 {len(hits) - 40} 筆略")

print("\n=== 3. 內容掃描：外部 SQL 函式／DDL／反鑑識設定（全表、全文字欄）")
hosts = {}
found = 0
for t in tables:
    cs = cols(t)
    for r in rows_of(t):
        for c in cs:
            v = r[c]
            if not isinstance(v, str) or SENS.search(c): continue
            if t in HOST_ONLY:
                for h in HOST.findall(v): hosts.setdefault((t, c), set()).add(h.lower())
                continue
            for h in HOST.findall(v): hosts.setdefault((t, c), set()).add(h.lower())
            for rx, label in ((EXT, "外部函式"), (DDL, "DDL"), (ANTI, "反鑑識")):
                for m in list(rx.finditer(v))[:3]:
                    found += 1
                    a, b = max(0, m.start() - 60), m.end() + 80
                    rid = r["id"] if "id" in cs else r["_rid"]
                    print(f"[{label}] {t}.{c} id={mask(rid, 40)}  …{mask(v[a:b], 160)}…")
print(f"（命中 {found} 處；SigNoz 內建 dashboard／告警的 SQL 也可能命中 DDL 字樣，逐筆看內容）")
print("\n--- 各表出現的對外網址主機（通知管道 webhook、dashboard 連結、SSO…；看有沒有不認識的）")
for (t, c), hs in sorted(hosts.items()):
    print(f"    {t}.{c}: {', '.join(sorted(hs))[:300]}")

print("\n=== 4. trace_funnel：steps 裡的 service／span 名稱有沒有夾帶 SQL（正常：只有一般名稱）")
if "trace_funnel" in tables:
    cs = cols("trace_funnel")
    bad = re.compile(r"['\\)(;]|--|/\*|\bSELECT\b|\bUNION\b|\bFROM\b", re.I)
    for r in con.execute('SELECT * FROM trace_funnel'):
        steps = r["steps"] if "steps" in cs else ""
        names = re.findall(r'"(?:service_name|span_name)"\s*:\s*"((?:[^"\\]|\\.)*)"', steps or "")
        sus = [n for n in names if bad.search(n)]
        # filters 等其他欄位也會被組進查詢；整段 steps 裡出現 SQL 關鍵字或註解就標出來
        whole = re.search(r"(?i)\bUNION\b|\bSELECT\b|--|/\*|;|\b(url|s3|remote|remoteSecure|file|mongodb|mysql|postgresql)\s*\(", steps or "")
        if whole and not sus: sus = ["（filters 等欄位）…" + (steps or "")[max(0, whole.start() - 60):whole.end() + 60]]
        meta = safe_row("trace_funnel", r, [c for c in cs if c != "steps"])
        print(f"{'!! ' if sus else '   '}{meta}")
        for n in sus: print(f"      可疑 step 名稱：{mask(n, 200)}")
else:
    print("（沒有 trace_funnel 表）")

print("\n=== 4b. SSO 設定（auth_domain.data 解析；client secret／服務帳號金鑰只回報「有沒有」，不印值）")
print("SigNoz 0.127 的 GET /api/v1/domains 會原樣回傳 clientSecret 與 serviceAccountJson：JWT 密鑰曾是空字串 → 一律當作已外洩，要輪換")
for t in ("auth_domain", "org_domains", "org_domains_new"):
    if t not in tables: continue
    cs = cols(t)
    for r in con.execute(f'SELECT * FROM "{t}"'):
        raw = r["data"] if "data" in cs else None
        meta = safe_row(t, r, [c for c in cs if c != "data"])
        try: cfg = json.loads(raw) if raw else {}
        except Exception: cfg = {}
        g, o, sm = cfg.get("googleAuthConfig") or {}, cfg.get("oidcConfig") or {}, cfg.get("samlConfig") or {}
        print(f"--- {t}: {meta}")
        print(f"    ssoEnabled={cfg.get('ssoEnabled')} ssoType={cfg.get('ssoType')}")
        if g:
            sa = g.get("serviceAccountJson") or ""
            try: sa_email = json.loads(sa).get("client_email", "?") if sa else ""
            except Exception: sa_email = "（無法解析）"
            print(f"    google: clientId={g.get('clientId')} client secret {'有' if g.get('clientSecret') else '無'} redirectURI={g.get('redirectURI')}")
            print(f"            fetchGroups={g.get('fetchGroups')} serviceAccountJson={'有 → 服務帳號 ' + sa_email + ' 的金鑰也要撤銷重發' if sa else '無'}")
            print(f"            domainToAdminEmail={g.get('domainToAdminEmail')}")
        if o: print(f"    oidc: issuer={o.get('issuer')} clientId={o.get('clientId')} client secret {'有' if o.get('clientSecret') else '無'}")
        if sm: print(f"    saml: entity={sm.get('samlEntity')} idp={sm.get('samlIdp')}")
        if cfg.get("roleMapping"): print(f"    roleMapping（群組 → SigNoz 角色；看有沒有把不認識的群組對到 ADMIN）: {json.dumps(cfg['roleMapping'], ensure_ascii=False)[:300]}")
        extra = sorted(set(cfg) - {"ssoEnabled", "ssoType", "googleAuthConfig", "oidcConfig", "samlConfig", "roleMapping"})
        if extra: print(f"    其他欄位: {extra}")

print("\n=== 5. 身分與存取相關表（全列，敏感欄位不印）")
IDENT = ["organizations", "users", "user_role", "role", "factor_password", "factor_api_key", "personal_access_token", "personal_access_tokens",
         "service_account", "service_account_role", "auth_token", "auth_domain", "org_domains", "invites", "user_invite",
         "reset_password_token", "reset_password_request", "ingestion_keys", "public_dashboard", "notification_channel",
         "notification_channels", "route_policy", "pipelines", "agent_config_versions", "agent_config_version", "cloud_integration", "sites"]
for t in IDENT:
    if t not in tables: continue
    cs = cols(t); rows = con.execute(f'SELECT * FROM "{t}"').fetchall()
    print(f"--- {t}（{len(rows)} 筆）")
    for r in rows[:60]: print("    " + safe_row(t, r, cs))
    if len(rows) > 60: print(f"    …其餘 {len(rows) - 60} 筆略")
PY
echo; echo "完整輸出：$OUT"
