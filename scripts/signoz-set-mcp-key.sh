#!/usr/bin/env bash
# 把剪貼簿裡的 SigNoz API key 寫進 ~/.claude.json 的 mcpServers.signoz.env.SIGNOZ_API_KEY（本機 MCP 工具用）。
#   key 不經過指令列、不印出；寫入前備份原檔（~/.claude.json.bak-<時間>，內含舊 key，確認新 key 可用後請刪）。
#   寫完用 port-forward（localhost:8080）驗證：讀 dashboard 要 200、寫入要 403（Viewer）。
# 用法：在 SigNoz 產生新 key 並複製後，執行 bash scripts/signoz-set-mcp-key.sh
#       之後重新啟動 Claude Code（MCP 只在啟動時讀設定），並到 SigNoz 撤銷舊 key。
set -u
pbpaste | python3 -c 'import json, os, sys, shutil, time
p = os.path.expanduser("~/.claude.json"); k = sys.stdin.read().strip()
if not (20 <= len(k) <= 200) or any(c.isspace() for c in k):
    sys.exit(f"剪貼簿內容不像 key（長度 {len(k)}），沒有寫入")
bak = p + ".bak-" + time.strftime("%Y%m%d%H%M%S"); shutil.copy2(p, bak); os.chmod(bak, 0o600)
d = json.load(open(p)); d["mcpServers"]["signoz"]["env"]["SIGNOZ_API_KEY"] = k
json.dump(d, open(p, "w"), ensure_ascii=False, indent=2)
print(f"已寫入（長度 {len(k)}），原檔備份在 {bak}")' || exit 1

K=$(python3 -c 'import json,os; print(json.load(open(os.path.expanduser("~/.claude.json")))["mcpServers"]["signoz"]["env"]["SIGNOZ_API_KEY"])')
r=$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 -H "SIGNOZ-API-KEY: $K" localhost:8080/api/v2/dashboards)
w=$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 -X POST -H "SIGNOZ-API-KEY: $K" -H 'Content-Type: application/json' --data '{}' localhost:8080/api/v2/dashboards)
echo "驗證（port-forward localhost:8080）：讀 ${r}　寫 ${w}（預期 讀 200、寫 403）"
[[ $r == 200 && $w == 403 ]] || { echo "不符預期：讀 000 代表 port-forward 沒開；讀 401 代表 key 錯；寫 200／400 代表這把 key 權限太大"; exit 1; }
echo "下一步：到 SigNoz 撤銷舊 key → 重新啟動 Claude Code → 確認可用後刪除備份檔"
