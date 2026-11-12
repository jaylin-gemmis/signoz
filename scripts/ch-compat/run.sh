#!/usr/bin/env bash
# ClickHouse 升版相容性測試（本機 docker，不碰叢集）。素材先用 export.sh 匯出到 $CH_COMPAT_DATA（預設 ~/ch-compat-data），
# dashboard JSON 放 $CH_COMPAT_DATA/dash/：要 v1 格式（例如 signoz/dashboards/backup-before-0135-*/ 的備份；0.135 起的 v2 尚未支援）。
#   A = OLD（線上現況）  B = NEW + compatibility 釘在 OLD 的版本  C = NEW 不釘
# 用法：bash scripts/ch-compat/run.sh all          （= up → test → downgrade，任一步失敗就停、非 0 結束）
#       bash scripts/ch-compat/run.sh up|test|downgrade|clean
#       OLD=clickhouse/clickhouse-server:25.5.6 NEW=clickhouse/clickhouse-server:25.12.11.4（預設）
# 容器一律 --network none（重放的 SQL 來自線上 query_log，不能讓它連外），帶 label chc.tool=ch-compat，只操作帶這個 label 的容器。
# 容器的資料 volume 裡是真實資料：測完 run.sh clean，再刪 $CH_COMPAT_DATA。
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
DATA=${CH_COMPAT_DATA:-$HOME/ch-compat-data}
OLD=${OLD:-clickhouse/clickhouse-server:25.5.6}
NEW=${NEW:-clickhouse/clickhouse-server:25.12.11.4}
NAMES=(chc-A chc-B chc-C chc-B-down chc-C-down)
LABEL=chc.tool=ch-compat
export CH_COMPAT_DATA=$DATA
py() { python3 "$HERE/harness.py" "$@"; }

# 同名容器存在但不是本工具建的（沒有 label）→ 拒絕，避免刪到別人的東西
remove_ours() {
  local n owner
  for n in "$@"; do
    owner=$(docker inspect -f '{{index .Config.Labels "chc.tool"}}' "$n" 2>/dev/null) || continue
    [[ $owner == ch-compat ]] || { echo "  已有同名容器 ${n} 但不是本工具建的，拒絕刪除"; return 1; }
    docker rm -fv "$n" >/dev/null || return 1
  done
}

start() {  # start <名稱> <image> [額外 docker 參數...]
  local name=$1 img=$2 i; shift 2
  docker run -d --name "$name" --label "$LABEL" --network none -e CLICKHOUSE_SKIP_USER_SETUP=1 --ulimit nofile=262144:262144 \
    -v "$DATA/cfg/cluster.xml:/etc/clickhouse-server/config.d/cluster.xml:ro" "$@" "$img" >/dev/null || return 1
  for i in $(seq 1 120); do
    docker exec "$name" clickhouse-client -q 'SELECT 1' >/dev/null 2>&1 && return 0
    [[ $(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null) == true ]] || break
    sleep 1
  done
  echo "  ${name} 沒有起來："; docker logs --tail 20 "$name" 2>&1; return 1
}

up() {
  local f c pin got
  for f in schema.jsonl operators.native traces.native.gz logs.native.gz queries.native.gz PARAMS.tsv; do
    [[ -s $DATA/$f ]] || { echo "缺 $DATA/${f}，先跑 export.sh"; return 1; }
  done
  compgen -G "$DATA/dash/*.json" >/dev/null || { echo "缺 $DATA/dash/*.json（v1 格式，例如 signoz/dashboards/backup-before-0135-*/ 的備份）"; return 1; }
  remove_ours "${NAMES[@]}" || return 1
  pin=$(docker run --rm --network none --entrypoint clickhouse "$OLD" local -q "SELECT splitByChar('.', version())[1] || '.' || splitByChar('.', version())[2]") || return 1
  mkdir -p "$DATA/cfg"
  echo '<clickhouse><remote_servers><cluster><shard><replica><host>localhost</host><port>9000</port></replica></shard></cluster></remote_servers></clickhouse>' > "$DATA/cfg/cluster.xml"
  echo "<clickhouse><profiles><default><compatibility>${pin}</compatibility></default></profiles></clickhouse>" > "$DATA/cfg/compat-pin.xml"
  chmod 755 "$DATA/cfg"; chmod 644 "$DATA/cfg/"*.xml   # 容器內 clickhouse 使用者要讀得到（只是設定，沒有資料）
  start chc-A "$OLD" || return 1
  start chc-B "$NEW" -v "$DATA/cfg/compat-pin.xml:/etc/clickhouse-server/users.d/compat-pin.xml:ro" || return 1
  start chc-C "$NEW" || return 1
  for c in chc-A chc-B chc-C; do
    docker exec "$c" mkdir -p /var/lib/clickhouse/user_files/compat || return 1
    for f in operators.native traces.native.gz logs.native.gz queries.native.gz; do
      docker cp "$DATA/$f" "$c:/var/lib/clickhouse/user_files/compat/$f" >/dev/null || return 1
    done
    docker exec -u root "$c" chown -R clickhouse:clickhouse /var/lib/clickhouse/user_files || return 1
    got=$(docker exec "$c" clickhouse-client -q "SELECT version() || ' compatibility=' || getSetting('compatibility')")
    echo "  ${c}：${got}"
    case $c in   # B 一定要吃到 pin、C 一定不能有，否則 B vs A 測不到釘版的效果
      chc-B) [[ $got == *"compatibility=${pin}" ]] || { echo "  chc-B 的 compatibility 不是 ${pin}"; return 1; } ;;
      chc-C) [[ $got == *"compatibility=" ]] || { echo "  chc-C 不該有 compatibility"; return 1; } ;;
    esac
  done
}

test_() { py setup && py run; }

downgrade() {
  local rc=0
  trap 'rm -f "$DATA/snap_A.json" "$DATA/snap_B_down.json"; trap - RETURN' RETURN   # 快照內是查詢結果（真實資料），任何離開路徑都刪
  echo "=== 新版重寫所有 part；A 也合併到同樣狀態後存基準快照"
  py rewrite A && py rewrite B && py rewrite C && py snap A "$DATA/snap_A.json" || return 1
  docker stop -t 60 chc-B chc-C >/dev/null || return 1
  echo "=== 同一份資料改用 ${OLD} 啟動"
  remove_ours chc-B-down chc-C-down || return 1
  start chc-B-down "$OLD" --volumes-from chc-B || return 1
  py downgraded B_down yes || rc=1
  echo "  （對照組：沒釘版的 C 降版，預期會壞）"
  if start chc-C-down "$OLD" --volumes-from chc-C; then py downgraded C_down no; else echo "  chc-C-down 起不來（對照組，不影響結果）"; fi
  echo "=== 降版後的 B 對 A（同為 ${OLD} 執行檔，差異只可能來自資料）"
  py snap B_down "$DATA/snap_B_down.json" && py cmp "$DATA/snap_A.json" "$DATA/snap_B_down.json" || rc=1
  [[ $rc == 0 ]] && echo "結果：釘版後可以降版" || echo "結果：釘版後降版有問題，看上面"
  return $rc
}

clean() {
  local ids
  ids=$(docker ps -aq --filter "label=$LABEL")
  [[ -z $ids ]] && { echo "沒有本工具的容器"; return 0; }
  docker rm -fv $ids >/dev/null || { echo "刪除失敗"; return 1; }
  echo "容器與資料 volume 已刪；素材還在 ${DATA}（確認不再需要就 rm -rf）"
}

case ${1:-} in
  up) up ;;
  test) test_ ;;
  downgrade) downgrade ;;
  clean) clean ;;
  all) up && test_ && downgrade ;;
  *) sed -n '2,9p' "$0"; exit 2 ;;
esac
