#!/usr/bin/env bash
# 唯讀：用 SigNoz v2 dashboard API（0.135 起）列出 dashboard 變數的預設值，確認 v1→v2 轉換沒有把「全選」寫死成一串值。
#   經 kubectl port-forward 連 pod（另一個終端機：kubectl -n signoz port-forward pod/signoz-0 8080:8080）。
#   API key 讀 ~/.claude.json 的 mcpServers.signoz.env.SIGNOZ_API_KEY（不印出）。
#   v2 是 Perses 結構，欄位名稱不寫死：遞迴找「有名稱、且帶 default／allowAll 類欄位」的物件。
# 用法：bash scripts/signoz-dash-v2-vars.sh [uuid …]        預設 Game Monitor、Legacy、Error Handle
set -u
URL=${SIGNOZ_URL:-http://localhost:8080}
UUIDS=("$@"); [[ ${#UUIDS[@]} -gt 0 ]] || UUIDS=(019eab85-c93f-71c5-a5df-a92a6e4c91de 019ff544-38a7-767b-add1-2a5bc71af0c6 019eab85-7214-7019-9506-dd76a2247159)
K=$(python3 -c 'import json,os; print(json.load(open(os.path.expanduser("~/.claude.json")))["mcpServers"]["signoz"]["env"]["SIGNOZ_API_KEY"])' 2>/dev/null) || { echo "讀不到 SIGNOZ_API_KEY"; exit 1; }
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
for u in "${UUIDS[@]}"; do
  code=$(curl -s -o "$T/d.json" -w '%{http_code}' -H "SIGNOZ-API-KEY: $K" "$URL/api/v2/dashboards/$u")
  [[ $code == 200 ]] || { echo "== ${u}：HTTP ${code}（port-forward 開了嗎？）$(head -c 150 "$T/d.json")"; continue; }
  python3 - "$T/d.json" "$u" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
title = None
def find_title(o):
    global title
    if isinstance(o, dict):
        if title is None and isinstance(o.get("display"), dict) and isinstance(o["display"].get("name"), str) and "variables" in o:
            title = o["display"]["name"]   # Perses：spec.display.name
        for k in ("title", "displayName"):
            if title is None and isinstance(o.get(k), str): title = o[k]
        for v in o.values(): find_title(v)
    elif isinstance(o, list):
        for v in o: find_title(v)
find_title(d)
print(f"== {title or sys.argv[2]}")
found = 0
def walk(o):
    global found
    if isinstance(o, dict):
        keys = set(o)
        dflt = [k for k in keys if "default" in k.lower()]
        allk = [k for k in keys if "allowall" in k.lower() or k == "allSelected"]
        name = o.get("name") if isinstance(o.get("name"), str) else (o.get("display") or {}).get("name") if isinstance(o.get("display"), dict) else None
        if name and (dflt or allk):
            found += 1
            dv = o.get(dflt[0]) if dflt else None
            n = len(dv) if isinstance(dv, list) else (0 if dv in (None, "", {}) else 1)
            show = (str(dv)[:60] if n else "")
            print(f"  {name:<16} {'、'.join(f'{k}={o[k]}' for k in allk) or '-':<22} 預設值筆數={n} {show}")
        for v in o.values(): walk(v)
    elif isinstance(o, list):
        for v in o: walk(v)
walk(d)
if not found: print("  （找不到變數欄位：v2 結構和預期不同，改用瀏覽器確認）")
PY
done
