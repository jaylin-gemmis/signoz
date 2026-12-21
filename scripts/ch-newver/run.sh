#!/usr/bin/env bash
# 新 cluster（sre-internal-eks）元件升版的本機驗證：用 docker 照 sre-internal-eks/ 的 CHI／CHK 起一套
# Keeper×3＋ClickHouse×2（版本取自 CRD 的 image），跑我們既有的驗證腳本與 SigNoz 新版，確認升版不改變行為。
# 只碰本機 docker（容器都帶 label ch-newver=1、網路 chnv），不連任何 k8s cluster。
#
# 跟線上一樣的地方：
#   ClickHouse／Keeper 設定檔是用 operator（版本 OP_VER）自己的程式碼從 CRD 產生的（chigen/），不是手抄；
#   operator 的預設設定來自 helm template＋sre-internal-eks/clickhouse-operator-values.yaml；
#   主機名稱、pod 名稱、cluster secret 環境變數、CLICKHOUSE_SKIP_USER_SETUP 都照 operator；
#   docker 網段 10.12.250.0/24 落在 CHI 帳號允許的 10.12.0.0/16 內（服務帳號從「pod IP」連線，跟線上相同）；
#   驗證腳本原封不動執行（bin/kubectl 把 kubectl 轉成 docker），密碼由 ch-app-users.sh BOOTSTRAP 產生。
# 刻意不同的地方（測不到的部分見最後的說明）：
#   s3_cold 冷層改指本機 SeaweedFS（測試專用設定檔 zz-chnv-test-s3.xml，只覆蓋 endpoint 與認證）；
#   BOOTSTRAP 寫雜湊的是 $CHNV_DIR/repo 裡的複本，不會改到 repo 的 CRD。
#
# 用法（在 repo 任何位置）：
#   bash scripts/ch-newver/run.sh all       prepare → up → migrate → init-mv → ingest → signoz → verify → bi
#   bash scripts/ch-newver/run.sh <stage>   單跑一段（up 之後的各段可重跑）
#   bash scripts/ch-newver/run.sh down      刪掉所有測試容器與網路（快取保留在 $CHNV_CACHE）
# 需要：docker、go、helm、ruby、curl、rsync。第一次會下載 operator 原始碼與兩個 chart（放 ~/.cache/ch-newver）。
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
CACHE=${CHNV_CACHE:-$HOME/.cache/ch-newver}
export CHNV_DIR=${CHNV_DIR:-$CACHE/work}
export CHNV_NET=chnv
export CHNV_RUN=$HERE/run.sh
SUBNET=10.12.250.0/24
IP_CH=(10.12.250.11 10.12.250.12)
IP_KEEPER=(10.12.250.21 10.12.250.22 10.12.250.23)
BI_S3_HOST=signozformat-data.s3.ap-southeast-1.amazonaws.com   # 與 CHI remote_url_allow_hosts 相同
IP_S3=10.12.250.30 IP_SIGNOZ=10.12.250.40 IP_COLLECTOR=10.12.250.41 IP_DAL=10.12.250.31
OPERATOR_POD_IP=10.12.250.250   # operator 帳號只允許這個 IP（沒有容器用它）
OP_VER=0.27.4
SZ_CHART_VER=1.1.2
OLD_CH_IMG=clickhouse/clickhouse-server:25.12.11.4   # 舊 cluster 現行版本，BI Parquet 比對用
S3_IMG=chrislusf/seaweedfs@sha256:f26673b1a6c7545d8b68f70513ebe07b71d2c5d1173357039e5b679bcb5ea168
CTX=chnv-test-context            # 假的 kube context：用來確認 ch-app-users.sh 每個 kubectl 都有帶 --context
CHI_CRD=$REPO/sre-internal-eks/clickhouse.yaml
CHK_CRD=$REPO/sre-internal-eks/clickhouse-keeper.yaml
CH_PODS=(chi-signoz-cluster-0-0-0 chi-signoz-cluster-0-1-0)
CH_HOSTS=(chi-signoz-cluster-0-0 chi-signoz-cluster-0-1)
KEEPER_PODS=(chk-signoz-keeper-0-0-0 chk-signoz-keeper-0-1-0 chk-signoz-keeper-0-2-0)
LBL=(--label ch-newver=1)

img_of() { ruby -ryaml -e 'd = YAML.load_file(ARGV[0]); puts d.dig("spec","templates","podTemplates",0,"spec","containers",0,"image")' "$1"; }
CH_IMG=$(img_of "$CHI_CRD")
KEEPER_IMG=$(img_of "$CHK_CRD")
log() { printf '\n\033[1m=== %s\033[0m\n' "$*"; }
die() { echo "!! $*" >&2; exit 1; }
# ---- 安全邊界：只碰本機 docker、只碰帶 label 的容器、只清自己的工作目錄、kubectl 一律走替身
docker_local() {  # 目前的 docker endpoint 必須是本機 unix socket（遠端 context／tcp DOCKER_HOST 一律拒絕）
  local ep; ep=${DOCKER_HOST:-$(docker context inspect -f '{{.Endpoints.docker.Host}}' 2>/dev/null || true)}
  [[ $ep == unix://* ]] || die "docker endpoint 不是本機 unix socket（${ep:-讀不到}），中止"
}
own() {  # own <容器>：存在且帶 ch-newver=1 才回 0；存在但不是測試容器 → 中止
  local l; l=$(docker inspect -f '{{index .Config.Labels "ch-newver"}}' "$1" 2>/dev/null) || return 1
  [[ $l == 1 ]] || die "容器 $1 不是本測試建立的（沒有 label ch-newver=1），不碰它"
}
rm_test() { local c; for c in "$@"; do if own "$c"; then docker rm -f -v "$c" >/dev/null; fi; done; }   # -v：連匿名 volume 一起清
chq() { own "$1" || die "測試容器 $1 不存在（先跑 up）"; docker exec -i "$1" clickhouse-client -q "$2"; }   # 以 default 在 pod 內執行（同 kubectl exec）
as_user() {  # as_user <帳號> <pod> <查詢>：密碼經 stdin 進容器的環境變數（同 ch-phase2-verify.sh），輸出結果或錯誤；不因查詢失敗中止
  own "$2" || die "測試容器 $2 不存在（先跑 up）"
  pw_of "$1" | docker exec -i "$2" sh -c 'IFS= read -r CLICKHOUSE_PASSWORD; export CLICKHOUSE_PASSWORD; clickhouse-client --user "$1" -q "$2" 2>&1' sh "$1" "$3" 2>&1 || true
}
MARK=.ch-newver-work
need_work() { [[ -f $CHNV_DIR/$MARK ]] || die "CHNV_DIR=${CHNV_DIR} 不是本測試的工作目錄（先跑 up）"; }
workdir_reset() {  # 只有「不存在」或「有本測試標記」的目錄才清掉重建（防 CHNV_DIR 誤設成 repo 之類）
  if [[ -e $CHNV_DIR ]]; then
    [[ -f $CHNV_DIR/$MARK ]] || die "CHNV_DIR=${CHNV_DIR} 已存在但不是本測試的工作目錄（缺 ${MARK}），不刪"
    rm -rf "$CHNV_DIR"
  fi
  mkdir -p "$CHNV_DIR/state" "$CHNV_DIR/secrets" && touch "$CHNV_DIR/$MARK"
}
in_stub() {  # in_stub <指令…>：在「kubectl 只能是替身」的環境跑（替身失效時也連不到任何 cluster）
  ( export PATH=$HERE/bin:$PATH KUBECONFIG=/dev/null
    [[ -x $HERE/bin/kubectl && $(command -v kubectl) == "$HERE/bin/kubectl" ]] || die "kubectl 沒有解析到替身 ${HERE}/bin/kubectl，中止"
    "$@" )
}
pw_of() { ruby -rjson -rbase64 -e 'print Base64.decode64(JSON.parse(File.read(ARGV[0]))["data"]["password"])' "$CHNV_DIR/secrets/clickhouse-${1//_/-}.json"; }
envfile() {  # envfile <檔名> KEY=VALUE…：密碼只寫進 600 的檔案給 docker --env-file，不出現在指令列
  local f=$CHNV_DIR/env/$1; shift; mkdir -p "$CHNV_DIR/env"; ( umask 077; printf '%s\n' "$@" > "$f" ); echo "$f"
}
randpw() {  # 32 字元英數字；tr 被 head 關掉的 SIGPIPE 在 pipefail 下不能讓腳本默默結束
  local p; p=$(LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom 2>/dev/null | head -c 32 || true)
  [[ ${#p} == 32 ]] || die "產生隨機字串失敗"; printf %s "$p"
}
wait_for() {  # wait_for <秒> <說明> <指令…>
  local n=$1 what=$2; shift 2
  for ((i = 0; i < n; i++)); do "$@" >/dev/null 2>&1 && return 0; sleep 1; done
  die "等不到：${what}"
}

# ---------------------------------------------------------------- prepare：下載、編譯、render
stage_prepare() {
  log "prepare（operator ${OP_VER} 原始碼與 chart、SigNoz chart ${SZ_CHART_VER}）"
  for c in docker go helm ruby curl rsync; do command -v $c >/dev/null || die "缺少 $c"; done
  mkdir -p "$CACHE"
  local src=$CACHE/clickhouse-operator-release-$OP_VER
  # 每個下載都先進暫存目錄，完整成功才改名成快取路徑（中斷的下載不會被當成快取）
  local tmp
  if [[ ! -d $src ]]; then
    tmp=$(mktemp -d "$CACHE/dl.XXXXXX")
    curl -fsSL "https://github.com/Altinity/clickhouse-operator/archive/refs/tags/release-${OP_VER}.tar.gz" | tar -xz -C "$tmp" \
      || { rm -rf "$tmp"; die "下載 operator 原始碼失敗"; }
    mv "$tmp/clickhouse-operator-release-$OP_VER" "$src" && rm -rf "$tmp"
  fi
  mkdir -p "$CACHE/charts"
  if [[ ! -d $CACHE/charts/altinity-clickhouse-operator-$OP_VER ]]; then
    tmp=$(mktemp -d "$CACHE/dl.XXXXXX")
    helm pull altinity-clickhouse-operator --repo https://altinity.github.io/clickhouse-operator --version "$OP_VER" --untar --untardir "$tmp" \
      || { rm -rf "$tmp"; die "下載 operator chart 失敗"; }
    mv "$tmp" "$CACHE/charts/altinity-clickhouse-operator-$OP_VER"
  fi
  if [[ ! -d $CACHE/charts/signoz-$SZ_CHART_VER ]]; then
    tmp=$(mktemp -d "$CACHE/dl.XXXXXX")
    helm pull signoz --repo https://charts.signoz.io --version "$SZ_CHART_VER" --untar --untardir "$tmp" \
      || { rm -rf "$tmp"; die "下載 SigNoz chart 失敗"; }
    mv "$tmp" "$CACHE/charts/signoz-$SZ_CHART_VER"
  fi
  # chigen 放進 operator 原始碼樹裡編譯（用 operator 自己的 go.mod／依賴版本）
  mkdir -p "$src/cmd/chigen" && cp "$HERE/chigen/main.go" "$src/cmd/chigen/main.go"
  (cd "$src" && go build -o "$CACHE/chigen" ./cmd/chigen)
  # operator 的設定目錄：helm template（用我們的 values）攤成 /etc/clickhouse-operator 的結構
  rm -rf "$CACHE/chop" && mkdir -p "$CACHE/chop"
  helm template clickhouse-operator "$CACHE/charts/altinity-clickhouse-operator-$OP_VER/altinity-clickhouse-operator" \
    -n sre-clickhouse -f "$REPO/sre-internal-eks/clickhouse-operator-values.yaml" > "$CACHE/operator-render.yaml"
  ruby -ryaml -rfileutils -e '
    m = { "clickhouse-operator-files" => "", "clickhouse-operator-confd-files" => "chi/conf.d", "clickhouse-operator-configd-files" => "chi/config.d",
          "clickhouse-operator-templatesd-files" => "chi/templates.d", "clickhouse-operator-usersd-files" => "chi/users.d",
          "clickhouse-operator-keeper-confd-files" => "chk/conf.d", "clickhouse-operator-keeper-configd-files" => "chk/keeper_config.d",
          "clickhouse-operator-keeper-templatesd-files" => "chk/templates.d", "clickhouse-operator-keeper-usersd-files" => "chk/users.d" }
    seen = []
    YAML.load_stream(File.read(ARGV[0])).compact.select { |d| d["kind"] == "ConfigMap" }.each do |d|
      n = d["metadata"]["name"]; next unless m.key?(n); seen << n
      dir = File.join(ARGV[1], m[n]); FileUtils.mkdir_p(dir)
      (d["data"] || {}).each { |f, c| File.write(File.join(dir, f), c) }
    end
    abort "operator render 少了 configmap：#{m.keys - seen}" unless (m.keys - seen).empty?' "$CACHE/operator-render.yaml" "$CACHE/chop"
  # SigNoz chart：取 collector 設定與各元件 image（values 用 chart 預設＋外部 ClickHouse；新 cluster 的 values 還沒寫）
  helm template signoz "$CACHE/charts/signoz-$SZ_CHART_VER/signoz" -n sre-signoz --set clickhouse.enabled=false \
    --set externalClickhouse.host=chi-signoz-cluster-0-0 --set externalClickhouse.cluster=cluster \
    --set externalClickhouse.user=signoz --set externalClickhouse.password=unused > "$CACHE/signoz-render.yaml"
  ruby -ryaml -e '
    docs = YAML.load_stream(File.read(ARGV[0])).compact
    cm = docs.find { |d| d["kind"] == "ConfigMap" && (d["data"] || {}).key?("otel-collector-config.yaml") } or abort "找不到 collector 設定"
    File.write(ARGV[1], cm["data"]["otel-collector-config.yaml"])
    imgs = docs.flat_map { |d| (d.dig("spec","template","spec","containers") || []) + (d.dig("spec","template","spec","initContainers") || []) }.map { |c| c["image"] }.uniq
    File.write(ARGV[2], imgs.join("\n") + "\n")' "$CACHE/signoz-render.yaml" "$CACHE/collector-config.yaml" "$CACHE/signoz-images.txt"
  echo "  operator ${OP_VER}、SigNoz chart ${SZ_CHART_VER} 的 image：$(tr '\n' ' ' < "$CACHE/signoz-images.txt")"
}
signoz_img() { grep -E "/signoz/signoz:|^signoz/signoz:" "$CACHE/signoz-images.txt" | head -1; }
collector_img() { grep -E "signoz-otel-collector:" "$CACHE/signoz-images.txt" | head -1; }

# ---------------------------------------------------------------- regen：CHI 狀態 → 設定檔（stub 的 patch chi 也呼叫這裡）
stage_regen() {
  [[ -f $CHNV_DIR/state/chi.json ]] || die "還沒有 CHI 狀態"
  local tmp=$CHNV_DIR/gen.tmp
  rm -rf "$tmp"
  OPERATOR_POD_IP=$OPERATOR_POD_IP "$CACHE/chigen" -chop "$CACHE/chop/config.yaml" -chi "$CHNV_DIR/state/chi.json" -chk "$CHK_CRD" \
    -ips "$(IFS=,; echo "${IP_CH[*]}")" -out "$tmp" 2>"$CHNV_DIR/chigen.log" || { tail -20 "$CHNV_DIR/chigen.log"; die "chigen 失敗"; }
  local p d
  for p in "${CH_PODS[@]}"; do
    for d in config.d users.d conf.d; do
      mkdir -p "$CHNV_DIR/mnt/$p/$d"
      rsync -a --delete --exclude 'zz-chnv-*' "$tmp/chi/$p/$d/" "$CHNV_DIR/mnt/$p/$d/"
    done
    cp "$HERE/zz-chnv-test-s3.xml" "$CHNV_DIR/mnt/$p/config.d/"
  done
  for p in "${KEEPER_PODS[@]}"; do
    for d in keeper_config.d conf.d; do
      mkdir -p "$CHNV_DIR/mnt/$p/$d"; rsync -a --delete "$tmp/chk/$p/$d/" "$CHNV_DIR/mnt/$p/$d/"
    done
  done
}

# ---------------------------------------------------------------- up：S3、Keeper、BOOTSTRAP、ClickHouse
run_app_users() {  # 以新 cluster 的參數跑 repo 複本裡的 ch-app-users.sh（kubectl 走 stub、每次都要帶 --context）
  in_stub env CHNV_EXPECT_CTX="$CTX" CHNV_NAMESPACES="sre-clickhouse sre-signoz" KCTX="$CTX" NS=sre-clickhouse SECRET_NS=sre-signoz \
    CRD=sre-internal-eks/clickhouse.yaml "$@" bash "$CHNV_DIR/repo/scripts/ch-app-users.sh"
}
stage_up() {
  [[ -x $CACHE/chigen ]] || stage_prepare
  docker network inspect "$CHNV_NET" >/dev/null 2>&1 && die "網路 ${CHNV_NET} 已存在：先跑 down"
  workdir_reset
  log "images：ClickHouse ${CH_IMG}、Keeper ${KEEPER_IMG}"
  docker network create --subnet "$SUBNET" "${LBL[@]}" "$CHNV_NET" >/dev/null

  log "S3（SeaweedFS，冷層 bucket signozdata-clickhouse）"
  # 也頂替 BI bucket 的正式網址（virtual-host 形式，network alias）：s3() 驗證走 CHI 真正的 remote_url_allow_hosts 項目，但不會連到 AWS
  docker run -d --name chnv-s3 --network "$CHNV_NET" --ip "$IP_S3" "${LBL[@]}" --network-alias "$BI_S3_HOST" \
    "$S3_IMG" server -s3 -s3.domainName="${BI_S3_HOST#*.}" -dir=/data >/dev/null
  wait_for 60 "S3" docker exec chnv-s3 sh -c 'wget -q -O /dev/null http://127.0.0.1:8333/ 2>&1 || wget -S -O /dev/null http://127.0.0.1:8333/ 2>&1 | grep -q HTTP/'
  docker exec chnv-s3 sh -c 'echo "s3.bucket.create -name signozdata-clickhouse" | weed shell' >/dev/null
  docker exec chnv-s3 sh -c 'echo "s3.bucket.create -name signozformat-data" | weed shell' >/dev/null   # BI s3() 驗證用（不連真的 AWS）

  log "假的 DAL（dal-gs.guardian.com:8080，operators 字典來源）"
  docker run -d --name chnv-dal --network "$CHNV_NET" --ip "$IP_DAL" "${LBL[@]}" --network-alias dal-gs.guardian.com \
    -v "$HERE/fake-dal.xml:/etc/clickhouse-server/config.d/zz-fake-dal.xml:ro" "$CH_IMG" >/dev/null
  wait_for 60 "假 DAL" docker exec chnv-dal bash -c "exec 3<>/dev/tcp/127.0.0.1/8080"

  # repo 複本：BOOTSTRAP 會把雜湊寫進 CRD，不能動到真的檔案；舊 CRD 要在（檢查沒沿用舊密碼）
  mkdir -p "$CHNV_DIR/repo/scripts" "$CHNV_DIR/repo/CRD" "$CHNV_DIR/repo/sre-internal-eks"
  cp "$REPO/scripts/ch-app-users.sh" "$CHNV_DIR/repo/scripts/"
  cp "$REPO/CRD/clickhouse.yaml" "$CHNV_DIR/repo/CRD/"
  cp "$CHI_CRD" "$CHNV_DIR/repo/sre-internal-eks/clickhouse.yaml"

  log "ch-app-users.sh BOOTSTRAP（CHI 不存在時：建 Secret、把雜湊寫進 CRD 複本）"
  run_app_users BOOTSTRAP=yes CONFIRM=yes
  grep -q '__SET_BY_scripts' "$CHNV_DIR/repo/sre-internal-eks/clickhouse.yaml" && die "BOOTSTRAP 後 CRD 複本還有佔位字串"
  # 等同 kubectl apply：CHI 狀態＝填好雜湊的 CRD
  ruby -rjson -ryaml -e 'File.write(ARGV[1], JSON.pretty_generate(YAML.load_file(ARGV[0])))' \
    "$CHNV_DIR/repo/sre-internal-eks/clickhouse.yaml" "$CHNV_DIR/state/chi.json"
  stage_regen

  log "Keeper ×3（${KEEPER_IMG}）"
  local i p
  for i in 0 1 2; do
    p=${KEEPER_PODS[$i]}
    docker run -d --name "$p" --hostname "$p" --network "$CHNV_NET" --ip "${IP_KEEPER[$i]}" "${LBL[@]}" \
      --network-alias "chk-signoz-keeper-0-$i" --network-alias "chk-signoz-keeper-0-$i-client.sre-signoz.svc.cluster.local" \
      -e CLICKHOUSE_DATA_DIR=/var/lib/clickhouse-keeper \
      -v "$CHNV_DIR/mnt/$p/keeper_config.d:/etc/clickhouse-keeper/keeper_config.d:ro" \
      -v "$CHNV_DIR/mnt/$p/conf.d:/etc/clickhouse-keeper/conf.d:ro" "$KEEPER_IMG" >/dev/null
  done
  for p in "${KEEPER_PODS[@]}"; do
    wait_for 90 "$p ruok" docker exec "$p" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9181; printf ruok >&3; [[ $(head -c 4 <&3) == imok ]]'
  done
  wait_for 90 "Keeper 選出 leader" docker exec "${KEEPER_PODS[0]}" bash -c 'for p in 0 1 2; do exec 3<>/dev/tcp/chk-signoz-keeper-0-$p/9181; printf mntr >&3; cat <&3; done | grep -q "zk_server_state.leader"'

  log "ClickHouse ×2（${CH_IMG}）"
  local secret
  secret=$(randpw)$(randpw | head -c 16)   # 48 字元，同 scripts/ch-cluster-secret.sh
  envfile cluster-secret "CLICKHOUSE_INTERNODE_CLUSTER_SECRET=$secret" >/dev/null; unset secret
  for i in 0 1; do
    p=${CH_PODS[$i]}
    docker run -d --name "$p" --hostname "$p" --network "$CHNV_NET" --ip "${IP_CH[$i]}" "${LBL[@]}" \
      --network-alias "${CH_HOSTS[$i]}" --network-alias clickhouse-signoz --memory 4g \
      --env-file "$CHNV_DIR/env/cluster-secret" -e CLICKHOUSE_SKIP_USER_SETUP=1 \
      -v "$CHNV_DIR/mnt/$p/config.d:/etc/clickhouse-server/config.d:ro" \
      -v "$CHNV_DIR/mnt/$p/users.d:/etc/clickhouse-server/users.d:ro" \
      -v "$CHNV_DIR/mnt/$p/conf.d:/etc/clickhouse-server/conf.d:ro" "$CH_IMG" >/dev/null
  done
  for p in "${CH_PODS[@]}"; do
    wait_for 180 "$p 啟動" chq "$p" "SELECT 1" || true
    chq "$p" "SELECT 1" >/dev/null 2>&1 || { docker logs --tail 40 "$p"; die "$p 起不來"; }
  done
  for p in "${CH_PODS[@]}"; do
    echo "  ${p}：$(chq "$p" "SELECT version(), (SELECT count() FROM system.zookeeper_connection), (SELECT groupArray(name) FROM system.disks)" | tr '\t' ' ')"
  done
}

# ---------------------------------------------------------------- migrate：SigNoz telemetrystore migrator（以 signoz 帳號）
stage_migrate() {
  local img; img=$(collector_img)
  log "SigNoz migrator（${img}，帳號 signoz，同 chart 1.x 的 Job：ready → bootstrap → sync up → async up）"
  local ef; ef=$(envfile migrator "SIGNOZ_OTEL_COLLECTOR_CLICKHOUSE_DSN=tcp://signoz:$(pw_of signoz)@${CH_HOSTS[0]}:9000" \
    SIGNOZ_OTEL_COLLECTOR_CLICKHOUSE_CLUSTER=cluster SIGNOZ_OTEL_COLLECTOR_TIMEOUT=10m SIGNOZ_OTEL_COLLECTOR_CLICKHOUSE_REPLICATION=true)
  local step
  for step in "ready" "bootstrap" "sync up" "async up"; do
    echo "  -- migrate ${step}"
    # shellcheck disable=SC2086
    docker run --rm --network "$CHNV_NET" "${LBL[@]}" --env-file "$ef" "$img" migrate $step > "$CHNV_DIR/migrate-${step// /-}.log" 2>&1 \
      || { tail -30 "$CHNV_DIR/migrate-${step// /-}.log"; die "migrate ${step} 失敗（完整紀錄 $CHNV_DIR/migrate-${step// /-}.log）"; }
  done
  for p in "${CH_PODS[@]}"; do
    echo "  ${p}：$(chq "$p" "SELECT count() FROM system.tables WHERE database LIKE 'signoz_%'") 張表"
  done
}

# ---------------------------------------------------------------- init-mv：clickhouse-init-chart 的 MV／字典（新 cluster 的 DAL 網址）
stage_init_mv() {
  log "clickhouse-init-chart 的 init.sql（以 default 在 pod 內執行；新 cluster 的 job 沒有可用帳號，見 CRD 註解）"
  helm template ci "$REPO/clickhouse-init-chart" --set dictionary.url=http://dal-gs.guardian.com:8080/api/v1/operators \
    | ruby -ryaml -e 'd = YAML.load_stream(STDIN.read).compact.find { |x| x["kind"] == "ConfigMap" }; print d["data"]["init.sql"]' > "$CHNV_DIR/init.sql"
  own "${CH_PODS[0]}" || die "測試容器 ${CH_PODS[0]} 不存在（先跑 up）"
  docker exec -i "${CH_PODS[0]}" clickhouse-client --multiquery < "$CHNV_DIR/init.sql" || die "init.sql 失敗"
  chq "${CH_PODS[0]}" "SELECT database, name, engine FROM clusterAllReplicas('cluster', system.tables) WHERE engine IN ('MaterializedView') OR name IN ('operators', 'operator_country') GROUP BY database, name, engine ORDER BY name FORMAT PrettyCompactMonoBlock"
  chq "${CH_PODS[0]}" "SELECT hostName(), name, status, type FROM clusterAllReplicas('cluster', system.dictionaries) ORDER BY 1, 2 FORMAT PrettyCompactMonoBlock"
}

# ---------------------------------------------------------------- ingest：collector（chart 預設設定）＋送 OTLP
stage_ingest() {
  local img; img=$(collector_img)
  log "otel collector（${img}，chart ${SZ_CHART_VER} 預設 pipeline，帳號 signoz）"
  rm_test chnv-collector
  local ef; ef=$(envfile collector CLICKHOUSE_HOST="${CH_HOSTS[0]}" CLICKHOUSE_PORT=9000 CLICKHOUSE_CLUSTER=cluster CLICKHOUSE_USER=signoz \
    "CLICKHOUSE_PASSWORD=$(pw_of signoz)" CLICKHOUSE_SECURE=false CLICKHOUSE_VERIFY=false CLICKHOUSE_DATABASE=signoz_metrics \
    CLICKHOUSE_TRACE_DATABASE=signoz_traces CLICKHOUSE_LOG_DATABASE=signoz_logs CLICKHOUSE_METER_DATABASE=signoz_meter \
    K8S_NODE_NAME=local K8S_POD_IP=$IP_COLLECTOR K8S_HOST_IP=127.0.0.1 K8S_POD_NAME=chnv-collector K8S_POD_UID=0 K8S_NAMESPACE=sre-signoz \
    LOW_CARDINAL_EXCEPTION_GROUPING=false)
  docker run -d --name chnv-collector --network "$CHNV_NET" --ip "$IP_COLLECTOR" "${LBL[@]}" --env-file "$ef" \
    -p 127.0.0.1:14318:4318 -v "$CACHE/collector-config.yaml:/conf/otel-collector-config.yaml:ro" \
    "$img" --config=/conf/otel-collector-config.yaml >/dev/null
  wait_for 60 "collector OTLP/HTTP" curl -s -o /dev/null -X POST -H 'Content-Type: application/json' -d '{}' http://127.0.0.1:14318/v1/traces
  local cq="SELECT (SELECT count() FROM signoz_traces.signoz_index_v3), (SELECT count() FROM signoz_logs.logs_v2), (SELECT count() FROM signoz_metrics.samples_v4)"
  local -a before=() after=() b a
  for i in 0 1; do before[$i]=$(chq "${CH_PODS[$i]}" "$cq"); done
  ruby "$HERE/otlp-sample.rb" http://127.0.0.1:14318 || die "送 OTLP 失敗"
  # OTLP 回 200 只代表 collector 收下；要等三種信號在「兩個 replica」都真的變多（batch 約 10 秒＋Distributed 轉送）
  local ok=0 k bad
  for ((k = 0; k < 90; k++)); do
    bad=0
    for i in 0 1; do
      after[$i]=$(chq "${CH_PODS[$i]}" "$cq")
      read -r -a b <<<"${before[$i]}"; read -r -a a <<<"${after[$i]}"
      ((a[0] > b[0] && a[1] > b[1] && a[2] > b[2])) || bad=1
    done
    ((bad)) || { ok=1; break; }
    sleep 1
  done
  for i in 0 1; do echo "  ${CH_PODS[$i]}（spans logs samples）：$(tr '\t' ' ' <<<"${before[$i]}") → $(tr '\t' ' ' <<<"${after[$i]}")"; done
  docker logs chnv-collector 2>&1 | grep -iE '"level":"(error|warn)"|\terror\t|\twarn\t' | head -10 || true
  ((ok)) || die "90 秒內 traces／logs／metrics 沒有全部寫進兩個 replica"
}

# ---------------------------------------------------------------- signoz：query-service 以只讀 signoz_query 連線
stage_signoz() {
  local img; img=$(signoz_img)
  log "SigNoz（${img}，ClickHouse 帳號 signoz_query、SQLite）"
  need_work; rm_test signoz-0
  rm -f "$CHNV_DIR/signoz-admin.json"   # 新容器＝新的 SQLite，舊的測試帳號不存在
  local ef; ef=$(envfile signoz SIGNOZ_TELEMETRYSTORE_PROVIDER=clickhouse \
    "SIGNOZ_TELEMETRYSTORE_CLICKHOUSE_DSN=tcp://signoz_query:$(pw_of signoz_query)@${CH_HOSTS[0]}:9000" \
    SIGNOZ_TELEMETRYSTORE_CLICKHOUSE_CLUSTER=cluster SIGNOZ_ALERTMANAGER_PROVIDER=signoz \
    SIGNOZ_ALERTMANAGER_SIGNOZ_EXTERNAL__URL=http://localhost:8080 SIGNOZ_EMAILING_ENABLED=false \
    SIGNOZ_PROMETHEUS_ACTIVE__QUERY__TRACKER_ENABLED=false \
    "SIGNOZ_TOKENIZER_JWT_SECRET=$(randpw)")
  # docker 沒有 k8s 的「-c signoz」：容器名稱 signoz-0，stub 只接受 -c signoz
  docker run -d --name signoz-0 --hostname signoz-0 --network "$CHNV_NET" --ip "$IP_SIGNOZ" "${LBL[@]}" --env-file "$ef" \
    -v /var/lib/signoz -p 127.0.0.1:18080:8080 "$img" >/dev/null   # 匿名 volume 當 chart 的 PVC signoz-db（SQLite）
  wait_for 120 "SigNoz /api/v1/health" curl -sf http://127.0.0.1:18080/api/v1/health
  # dashboard 不進 git（.gitignore）：有 CHNV_DASHBOARD 或本機有預設那份才測面板 SQL，沒有就明說跳過
  #   CHNV_DASHBOARD 可給多個檔案（冒號分隔），v1 匯出檔或 v2（/api/v2/dashboards/<id> 原樣）都可
  local smoke_rc=0 dash; local -a dargs=()
  if [[ -n ${CHNV_DASHBOARD:-} ]]; then
    IFS=: read -r -a dargs <<<"$CHNV_DASHBOARD"
    for dash in "${dargs[@]}"; do [[ -f $dash ]] || die "CHNV_DASHBOARD 裡的 ${dash} 不存在"; done
  else
    dash=$REPO/signoz/dashboards/game-monitor.2026-09-16.after-operator-country.json
    if [[ -f $dash ]]; then dargs=("$dash"); else echo "  ⚠️  沒有 dashboard JSON（${dash}）：跳過面板 SQL 測試（設 CHNV_DASHBOARD 指定）"; fi
  fi
  ruby "$HERE/signoz-smoke.rb" http://127.0.0.1:18080 "$CHNV_DIR/signoz-admin.json" ${dargs[@]+"${dargs[@]}"} || { echo "!! SigNoz API 冒煙測試有失敗（見上）"; smoke_rc=1; }
  log "signoz_query 在 ClickHouse 的錯誤（全部，不只 497／452）"
  chq "${CH_PODS[0]}" "SYSTEM FLUSH LOGS ON CLUSTER cluster FORMAT Null" >/dev/null 2>&1 || true
  chq "${CH_PODS[0]}" "SELECT hostName() AS h, exception_code AS code, count() AS n, substring(any(exception), 1, 160) AS sample FROM clusterAllReplicas('cluster', system.query_log) WHERE user = 'signoz_query' AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing') GROUP BY h, code ORDER BY n DESC FORMAT PrettyCompactMonoBlock"
  echo "  （空白＝沒有任何錯誤）"
  return "$smoke_rc"
}

# ---------------------------------------------------------------- verify：既有驗證腳本原封不動跑
stage_verify() {
  local rc=0
  log "ch-app-users.sh 一般模式（CONFIRM=yes：比對 CHI、登入兩顆、權限檢查）"
  run_app_users CONFIRM=yes || rc=1
  if [[ -s $CHNV_DIR/ctx-violations.log ]]; then echo "!! 有 kubectl 沒帶 --context："; cat "$CHNV_DIR/ctx-violations.log"; rc=1
  else echo "  ✅ ch-app-users.sh 的 $(grep -c "^$CTX " "$CHNV_DIR/kubectl-calls.log") 次 kubectl 都帶了 --context"; fi
  local s
  for s in "PHASE=a ch-phase2-verify.sh" "PHASE=b ch-phase2-verify.sh" "IMG=$CH_IMG ch-default-verify.sh" "signoz-sec-check.sh"; do
    log "$s"
    local pre=""; [[ $s == *" "* ]] && pre=${s% *}
    # shellcheck disable=SC2086
    ( cd "$REPO" && in_stub env CHNV_NAMESPACES="signoz" $pre bash "scripts/${s##* }" ) || rc=1
  done
  log "ClickHouse 26.x 預設值變更的對策（CHI profiles／settings）"
  local out url
  for p in "${CH_PODS[@]}"; do
    # 正式 BI 網址的主機名在測試網路裡解析到本機 SeaweedFS（不連 AWS），因此也驗到 remote_url_allow_hosts；
    # 查詢不帶金鑰＝走伺服器憑證那條路（26.7+ 沒開 s3_allow_server_credentials_in_user_queries 會 497）
    url="http://${BI_S3_HOST}:8333/chnv/probe-${p}.parquet"
    out=$(as_user bi_export "$p" "INSERT INTO FUNCTION s3('${url}', 'Parquet') SELECT number AS n FROM numbers(3) SETTINGS s3_truncate_on_insert = 1")
    [[ -z $out ]] && out=$(as_user bi_export "$p" "SELECT count() FROM s3('${url}', 'Parquet')")
    [[ $out == 3 ]] && echo "  ✅ ${p} bi_export 以伺服器憑證 s3() 寫入並讀回（profile app_bi 生效）" \
      || { echo "  ❌ ${p} bi_export 的 s3()：$(head -c 200 <<<"$out")"; rc=1; }
    out=$(as_user bi_export "$p" "SELECT getSetting('s3_allow_server_credentials_in_user_queries')")
    [[ $out == true || $out == 1 ]] || { echo "  ❌ ${p} bi_export 的 s3_allow_server_credentials_in_user_queries＝${out}"; rc=1; }
    out=$(as_user signoz "$p" "SELECT 1 SETTINGS s3_allow_server_credentials_in_user_queries = 1")
    [[ $out == *"Code: 452"* ]] && echo "  ✅ ${p} signoz 開不了 s3_allow_server_credentials_in_user_queries（452）" || { echo "  ❌ ${p} signoz 可以改：$(head -c 160 <<<"$out")"; rc=1; }
    out=$(as_user signoz "$p" "SELECT getSetting('async_insert')")
    [[ $out == "false" || $out == 0 ]] && echo "  ✅ ${p} signoz 的 async_insert＝0（同 25.12）" || { echo "  ❌ ${p} signoz 的 async_insert：${out}"; rc=1; }
    out=$(chq "$p" "SELECT getSetting('async_insert')" 2>&1 || true)
    [[ $out == "false" || $out == 0 ]] && echo "  ✅ ${p} default（維運 exec）的 async_insert＝0" || { echo "  ❌ ${p} default 的 async_insert：${out}"; rc=1; }
    out=$(chq "$p" "SELECT value FROM system.server_settings WHERE name = 'memory_worker_dynamic_hard_limit'" 2>&1 || true)
    [[ $out == 0 ]] && echo "  ✅ ${p} memory_worker_dynamic_hard_limit＝0" || { echo "  ❌ ${p} memory_worker_dynamic_hard_limit＝${out}"; rc=1; }
  done
  log "server 層設定（CHI settings 在 ${CH_IMG} 仍生效）"
  for p in "${CH_PODS[@]}"; do
    echo "  -- ${p}"
    chq "$p" "SELECT name, value, changed FROM system.server_settings WHERE name IN ('memory_worker_use_cgroup', 'memory_worker_correct_memory_tracker', 'max_server_memory_usage_to_ram_ratio') ORDER BY name FORMAT PrettyCompactMonoBlock"
    chq "$p" "SELECT policy_name, volume_name, disks FROM system.storage_policies WHERE policy_name = 'tiered' FORMAT PrettyCompactMonoBlock"
  done
  return $rc
}

# ---------------------------------------------------------------- bi：BI Parquet 匯出在新舊 ClickHouse 是否一致
stage_bi() {
  log "BI Parquet：同一份資料、同一支 SELECT 與 client 參數，${OLD_CH_IMG} vs ${CH_IMG}"
  need_work
  local d=$CHNV_DIR/bi; rm -rf "$d"; mkdir -p "$d"
  local cm=$REPO/bi-export-chart/templates/configmap.yaml
  # 欄位清單與 client 參數直接從 bi-export-chart 取（s3_truncate_on_insert 換成 file() 的對應設定）
  ruby -e 's = File.read(ARGV[0]); cols = s[/SELECT_COLUMNS="(.*?)"/m, 1] or abort "找不到 SELECT_COLUMNS"
           flags = s.scan(/--((?:prefer_column_name_to_alias|output_format_[a-z_]+)) (\S+)/).uniq
           abort "找不到 parquet 參數" if flags.empty?
           File.write(ARGV[1], cols); File.write(ARGV[2], flags.map { |k, v| "--#{k}=#{v}" }.join("\n") + "\n")' "$cm" "$d/columns.sql" "$d/flags.txt"
  # 來源：26.8 上 collector 剛寫的 signoz_index_v3（結構＋資料）；兩個版本都放進「單機 MergeTree」同一份
  chq "${CH_PODS[0]}" "SHOW CREATE TABLE signoz_traces.signoz_index_v3 FORMAT TSVRaw" > "$d/create.sql"
  ruby -e 's = File.read(ARGV[0]); s.sub!(/ENGINE = Replicated(\w*)MergeTree\([^)]*\)/, "ENGINE = \\1MergeTree")
           s.gsub!(/,?\s*storage_policy = \x27[^\x27]*\x27/, ""); s.sub!(/^TTL .*$/, ""); File.write(ARGV[0], s)' "$d/create.sql"
  local src_n; src_n=$(chq "${CH_PODS[0]}" "SELECT count() FROM signoz_traces.signoz_index_v3")
  ((src_n > 0)) || die "signoz_index_v3 沒有資料（先跑 ingest），空表比對沒有意義"
  docker exec "${CH_PODS[0]}" clickhouse-client -q "SELECT * FROM signoz_traces.signoz_index_v3 FORMAT Native" > "$d/data.native"
  local v img out
  for v in old new; do
    [[ $v == old ]] && img=$OLD_CH_IMG || img=$CH_IMG
    rm_test "chnv-bi-$v"
    docker run -d --name "chnv-bi-$v" "${LBL[@]}" -v "$d:/var/lib/clickhouse/user_files/bi" "$img" >/dev/null
    wait_for 60 "chnv-bi-$v" docker exec "chnv-bi-$v" clickhouse-client -q "SELECT 1"
    docker exec "chnv-bi-$v" clickhouse-client -q "CREATE DATABASE signoz_traces" || die "${img} 建 database 失敗"
    docker exec "chnv-bi-$v" clickhouse-client --enable_json_type 1 --allow_experimental_json_type 1 --multiquery --queries-file /var/lib/clickhouse/user_files/bi/create.sql \
      || die "${img} 建不出 signoz_index_v3（結構不相容？）"
    docker exec -i "chnv-bi-$v" clickhouse-client --enable_json_type 1 -q "INSERT INTO signoz_traces.signoz_index_v3 FORMAT Native" < "$d/data.native" \
      || die "${img} 匯入測試資料失敗"
    # shellcheck disable=SC2046
    docker exec "chnv-bi-$v" clickhouse-client $(cat "$d/flags.txt") --engine_file_truncate_on_insert 1 \
      -q "INSERT INTO FUNCTION file('bi/$v.parquet', 'Parquet') SELECT $(cat "$d/columns.sql") FROM signoz_traces.signoz_index_v3" \
      || die "${img} 匯出失敗"
  done
  # 兩個檔都用新版讀：欄位型別（含 Parquet 實體／邏輯型別）、列數、內容雜湊
  local r=chnv-bi-new q
  for v in old new; do
    docker exec $r clickhouse-client -q "DESCRIBE file('bi/$v.parquet', 'Parquet') FORMAT TSV" > "$d/$v.describe" || die "讀 $v.parquet 結構失敗"
    docker exec $r clickhouse-client -q "SELECT arrayStringConcat(arrayMap(c -> concat(c.path, ' ', c.physical_type, ' ', c.logical_type, ' def=', toString(c.max_definition_level), ' rep=', toString(c.max_repetition_level), ' ', c.compression), columns), '\n') FROM file('bi/$v.parquet', 'ParquetMetadata') FORMAT TSVRaw" > "$d/$v.parquet-schema" \
      || die "讀 $v.parquet 的 ParquetMetadata 失敗"
    q="SELECT count(), sum(cityHash64(*)) FROM file('bi/$v.parquet', 'Parquet')"
    docker exec $r clickhouse-client -q "$q" > "$d/$v.hash" || die "讀 $v.parquet 內容失敗"
  done
  local bad=0
  for v in old new; do
    [[ -s $d/$v.describe && -s $d/$v.parquet-schema ]] || { echo "  ❌ ${v} 的結構輸出是空的"; bad=1; }
    [[ $(cut -f1 "$d/$v.hash") == "$src_n" ]] || { echo "  ❌ ${v}.parquet 列數 $(cut -f1 "$d/$v.hash") ≠ 來源 ${src_n}"; bad=1; }
  done
  for x in describe parquet-schema hash; do
    if diff -u "$d/old.$x" "$d/new.$x" > "$d/diff.$x"; then echo "  ✅ ${x} 相同（$(wc -l < "$d/new.$x" | tr -d ' ') 行）"
    else echo "  ❌ ${x} 不同："; cat "$d/diff.$x"; bad=1; fi
  done
  echo "  列數／雜湊：$(cat "$d/new.hash")"
  rm_test chnv-bi-old chnv-bi-new
  return $bad
}

stage_down() {
  log "down：刪除測試容器與網路"
  local ids; ids=$(docker ps -aq --filter label=ch-newver=1)
  [[ -z $ids ]] || docker rm -f -v $ids >/dev/null   # -v：signoz-0 的 SQLite 匿名 volume 一起清
  if docker network inspect "$CHNV_NET" >/dev/null 2>&1; then
    [[ $(docker network inspect -f '{{index .Labels "ch-newver"}}' "$CHNV_NET") == 1 ]] || die "網路 ${CHNV_NET} 不是本測試建立的，不刪"
    docker network rm "$CHNV_NET" >/dev/null || die "刪除網路 ${CHNV_NET} 失敗"
  fi
  echo "  完成（快取留在 ${CACHE}；工作目錄 ${CHNV_DIR} 下次 up 會重建）"
}

[[ ${1:-} == prepare || -z ${1:-} ]] || docker_local
case ${1:-} in
  prepare) stage_prepare;; up) stage_up;; regen) stage_regen;; migrate) stage_migrate;; init-mv) stage_init_mv;;
  ingest) stage_ingest;; signoz) stage_signoz;; verify) stage_verify;; bi) stage_bi;; down) stage_down;;
  # 會繼續往下跑的 stage 用獨立程序執行：函式放在 || 左邊時 bash 會關掉它裡面的 set -e
  all) stage_prepare; stage_up; stage_migrate; stage_init_mv; stage_ingest
       rc=0; for st in signoz verify bi; do bash "$CHNV_RUN" "$st" || rc=1; done; exit $rc;;
  *) sed -n 2,22p "$0"; exit 2;;
esac
