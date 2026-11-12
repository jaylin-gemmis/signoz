#!/usr/bin/env bash
# 唯讀：ClickHouse 換版期間／之後的健康檢查（2026-11 為 25.5 → 25.12 寫的，之後每次升版可重用）。滾動升級中每顆 pod 換完跑一次。
#   1. 每顆的版本、uptime、compatibility（pin）、MergeTree part 格式設定（有 pin 時要維持舊版的值，才降得回去）
#   2. 壞 part（detached_parts，排除手動 detach 的）、唯讀 replica、複製佇列錯誤、卡住的 mutation
#   3. 沿用 ch-default-verify.sh 的 1–4（default 來源、跨 replica、collector 寫入與 Distributed 佇列、operator_country 字典）
# 用法：bash scripts/ch-upgrade-watch.sh        PIN=25.5（期望的 compatibility 值）；PIN=none＝已拔掉 pin（預設，2026-11-12 起）
set -u
NS=signoz
PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
PIN=${PIN:-none}
HERE=$(cd "$(dirname "$0")" && pwd)
ch() { kubectl -n $NS exec "$1" -c clickhouse -- clickhouse-client -q "$2" 2>&1; }
fail=0
ok() { echo "  ✅ $*"; }
ng() { echo "  ❌ $*"; fail=1; }

kubectl -n $NS get pods -l clickhouse.altinity.com/chi=signoz -o wide
for P in "${PODS[@]}"; do
  echo; echo "=== ${P}"
  r=$(ch "$P" "SELECT version(), uptime(), getSetting('compatibility') FORMAT TSV")
  read -r ver up compat <<<"$r"
  [[ $ver =~ ^[0-9]+\. ]] || { ng "連不上：$(head -c 200 <<<"$r")"; continue; }
  echo "  版本 ${ver}，uptime ${up}s"
  if [[ $PIN == none ]]; then [[ -z $compat ]] && ok "沒有 compatibility pin" || ng "compatibility=${compat}，pin 應已拔掉"
  else [[ $compat == "$PIN" ]] && ok "compatibility=${compat}" || ng "compatibility=${compat:-（空）}，預期 ${PIN}：沒有 pin 時新版寫的 part 舊版讀不回來"; fi
  # 這幾個設定 25.5 沒有（查不到 = 舊版）；新版 + pin 時要等於舊版格式
  fmt=$(ch "$P" "SELECT name || '=' || value FROM system.merge_tree_settings WHERE name IN ('string_serialization_version','serialization_info_version','object_serialization_version','object_shared_data_serialization_version','dynamic_serialization_version','escape_variant_subcolumn_filenames') ORDER BY name FORMAT TSV" | tr '\n' ' ')
  if [[ -z ${fmt// } ]]; then ok "part 格式：舊版（沒有這些設定）"
  elif [[ $PIN == none ]]; then ok "part 格式（無 pin，新版預設）：${fmt}"
  elif [[ $fmt == *"string_serialization_version=single_stream"* && $fmt == *"serialization_info_version=basic"* && $fmt == *"object_shared_data_serialization_version=map"* ]]; then ok "part 格式維持舊版：${fmt}"
  else ng "part 格式是新版：${fmt}（降版會讀不回來）"; fi
  # 讀不懂的 part 會以 broken*／unexpected* 移到 detached；ignored（開機時已被涵蓋）、clone（replica 重建）是正常殘留，平常就有
  d=$(ch "$P" "SELECT count() FROM system.detached_parts WHERE database LIKE 'signoz_%' AND match(ifNull(reason, ''), '^(broken|unexpected|covered-by-broken)')")
  [[ $d == 0 ]] && ok "沒有壞 part（broken／unexpected）" || { ng "壞 part ${d} 個："; ch "$P" "SELECT database, table, reason, count() FROM system.detached_parts WHERE database LIKE 'signoz_%' AND match(ifNull(reason, ''), '^(broken|unexpected|covered-by-broken)') GROUP BY ALL FORMAT PrettyCompactMonoBlock"; }
  echo "  這次開機後新增的 detached part（依原因）："
  ch "$P" "SELECT database, table, ifNull(reason, '') AS reason, count() AS n FROM system.detached_parts WHERE database LIKE 'signoz_%' AND modification_time >= now() - uptime() GROUP BY ALL ORDER BY n DESC FORMAT PrettyCompactMonoBlock"
  ro=$(ch "$P" "SELECT count() FROM system.replicas WHERE is_readonly OR is_session_expired")
  [[ $ro == 0 ]] && ok "replica 都可寫" || ng "${ro} 張表的 replica 唯讀或 ZooKeeper session 過期"
  echo "  複製佇列（最多前 5 張表）："
  ch "$P" "SELECT database, table, count() AS n, max(num_tries) AS max_tries, substring(argMax(last_exception, num_tries), 1, 120) AS last_err FROM system.replication_queue GROUP BY database, table ORDER BY n DESC LIMIT 5 FORMAT PrettyCompactMonoBlock"
  e=$(ch "$P" "SELECT count() FROM system.replication_queue WHERE num_tries > 10 AND last_exception != ''")
  [[ $e == 0 ]] && ok "複製佇列沒有反覆失敗的項目" || ng "複製佇列有 ${e} 筆重試超過 10 次"
  m=$(ch "$P" "SELECT count() FROM system.mutations WHERE NOT is_done AND latest_fail_reason != ''")
  [[ $m == 0 ]] && ok "沒有失敗中的 mutation" || ng "${m} 個 mutation 失敗中"
done

echo; echo "=== 連線、寫入、字典（ch-default-verify.sh 1–4）"
SKIP_EXTERNAL=yes bash "$HERE/ch-default-verify.sh" || fail=1

echo
[[ $fail == 0 ]] && echo "全部通過" || { echo "有項目失敗，看上面的 ❌"; exit 1; }
