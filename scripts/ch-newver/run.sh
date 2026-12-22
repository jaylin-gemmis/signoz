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
# SigNoz（migrator、collector、UI）：helm template＋sre-internal-eks/signoz-values.yaml 的產出照樣執行——env（含 Secret、$(VAR)）、
#   args、collector 設定都取自 render（render-env.rb），不是手抄；容器掛上正式的 DNS 名稱（ClickHouse Service、Kafka bootstrap），
#   values 不必為測試改任何字。資料路徑同線上：OTLP → producer（gateway chart 的 kafka exporter 設定）→ Kafka → collector → ClickHouse。
#   Kafka 是單機 apache/kafka（KRaft、PLAINTEXT、RF 1），topic 名稱／partition／max.message.bytes 同 kafka-ui 建的。
#
# 用法（在 repo 任何位置）：
#   bash scripts/ch-newver/run.sh all       prepare → up → migrate → init-mv → ingest → gateway → signoz → verify → bi → bimodes
#   bash scripts/ch-newver/run.sh <stage>   單跑一段（up 之後的各段可重跑）
#   bash scripts/ch-newver/run.sh down      刪掉所有測試容器與網路（快取保留在 $CHNV_CACHE）
# 需要：docker、go、helm、ruby、curl、rsync。第一次會下載 operator 原始碼與兩個 chart（放 ~/.cache/ch-newver）。
set -euo pipefail
# 內嵌 ruby -e 有中文字面：不論操作人員的 locale（LC_ALL=C 時 Ruby 會當 US-ASCII 報 invalid multibyte char），原始碼一律當 UTF-8
export RUBYOPT="-Ku${RUBYOPT:+ $RUBYOPT}"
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
IP_S3=10.12.250.30 IP_SIGNOZ=10.12.250.40 IP_COLLECTOR=10.12.250.41 IP_DAL=10.12.250.31 IP_KAFKA=10.12.250.50 IP_PRODUCER=10.12.250.42
# 線上的 DNS 名稱（signoz-values.yaml 寫的就是這兩個；values 改了而這裡沒跟上，測試會連不到而失敗——這是刻意的）
CH_SVC=clickhouse-signoz.sre-clickhouse.svc.cluster.local
KAFKA_HOST=kafka-bootstrap.kafka.svc.cluster.local KAFKA_PORT=9093
# kafka-ui 上建的 topic（2026-12-21）：名稱 partitions（max.message.bytes 5242880、retention 1 天；本機單 broker 所以 RF 1）
KAFKA_TOPICS=("signoz-traces-v1 6" "signoz-logs-v1 4" "signoz-metrics-v1 2")
KAFKA_IMG=apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7
SZ_VALUES=$REPO/sre-internal-eks/signoz-values.yaml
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
  render_signoz
  echo "  operator ${OP_VER}、SigNoz chart ${SZ_CHART_VER} 的 image：$(tr '\n' ' ' < "$CACHE/signoz-images.txt")"
}
# SigNoz chart 用新 cluster 的 values render（每個用到它的 stage 都重 render：values 改了不必重跑 prepare）。
#   collector 的 ConfigMap 攤成 $CACHE/collector-conf/（掛到容器 /conf，同 chart 的 volume）；各元件 image 存 signoz-images.txt。
render_signoz() {
  [[ -d $CACHE/charts/signoz-$SZ_CHART_VER/signoz ]] || die "沒有 SigNoz chart（先跑 prepare）"
  helm template signoz "$CACHE/charts/signoz-$SZ_CHART_VER/signoz" -n sre-signoz -f "$SZ_VALUES" > "$CACHE/signoz-render.yaml" \
    || die "helm template signoz（${SZ_VALUES}）失敗"
  rm -rf "$CACHE/collector-conf"; mkdir -p "$CACHE/collector-conf"
  ruby -ryaml -e '
    docs = YAML.load_stream(File.read(ARGV[0])).compact
    cm = docs.find { |d| d["kind"] == "ConfigMap" && (d["data"] || {}).key?("otel-collector-config.yaml") } or abort "找不到 collector 設定"
    cm["data"].each { |f, c| File.write(File.join(ARGV[1], f), c) }
    imgs = docs.flat_map { |d| (d.dig("spec","template","spec","containers") || []) + (d.dig("spec","template","spec","initContainers") || []) }.map { |c| c["image"] }.uniq
    File.write(ARGV[2], imgs.join("\n") + "\n")' "$CACHE/signoz-render.yaml" "$CACHE/collector-conf" "$CACHE/signoz-images.txt"
}
# render_env <Kind> <名稱> <容器> <env 檔名> [field.<path>=<值> …]：render 裡該容器的 env → $CHNV_DIR/env/<檔名>（600）；stdout 印 args（JSON）
render_env() {
  local kind=$1 name=$2 c=$3 f=$CHNV_DIR/env/$4; shift 4; mkdir -p "$CHNV_DIR/env"
  CHNV_DIR=$CHNV_DIR ruby "$HERE/render-env.rb" "$CACHE/signoz-render.yaml" "$kind" "$name" "$c" "$f" "$@" || die "解析 ${kind}/${name}/${c} 的 env 失敗"
}
json_args() { ruby -rjson -e 'JSON.parse(ARGV[0]).each { |a| print a, "\0" }' "$1"; }   # JSON → NUL 分隔（給 read -d ""）
# split_argv <render_env 的輸出>：RR_EP＝docker run 的 entrypoint 選項（k8s 有 command 時為 --entrypoint <command[0]>，否則空）、
#   RR_ARGV＝接在 image 後面的參數（command[1..]＋args）。兩者都用 ${X[@]+"${X[@]}"} 展開（bash 3.2 的空陣列＋set -u）。
split_argv() {
  local i first=1; RR_EP=(); RR_ARGV=()
  while IFS= read -r -d '' i; do
    if ((first)); then first=0; [[ -z $i ]] || RR_EP=(--entrypoint "$i"); else RR_ARGV+=("$i"); fi
  done < <(json_args "$1")
  ((first == 0)) || die "render_env 沒有輸出 argv"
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

  log "Kafka（${KAFKA_IMG%@*}，KRaft 單機、PLAINTEXT ${KAFKA_HOST}:${KAFKA_PORT}、不自動建 topic）"
  docker run -d --name chnv-kafka --hostname chnv-kafka --network "$CHNV_NET" --ip "$IP_KAFKA" "${LBL[@]}" --network-alias "$KAFKA_HOST" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9094 \
    -e KAFKA_LISTENERS="PLAINTEXT://:${KAFKA_PORT},CONTROLLER://127.0.0.1:9094" -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://${KAFKA_HOST}:${KAFKA_PORT}" \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    "$KAFKA_IMG" >/dev/null
  wait_for 90 "Kafka" docker exec chnv-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:${KAFKA_PORT}" --list
  local t tn tp
  for t in "${KAFKA_TOPICS[@]}"; do
    read -r tn tp <<<"$t"
    docker exec chnv-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:${KAFKA_PORT}" --create --topic "$tn" \
      --partitions "$tp" --replication-factor 1 --config max.message.bytes=5242880 --config retention.ms=86400000 >/dev/null || die "建 topic ${tn} 失敗"
  done
  echo "  topics：$(docker exec chnv-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:${KAFKA_PORT}" --describe 2>/dev/null | awk '/PartitionCount/{printf "%s(%s) ", $2, $6}')"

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
      --network-alias "${CH_HOSTS[$i]}" --network-alias "$CH_SVC" --network-alias clickhouse-signoz --memory 4g \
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

# ---------------------------------------------------------------- migrate：chart 的 telemetrystore-migrator Job（以 signoz 帳號）
stage_migrate() {
  need_work; render_signoz
  local job c args i name img
  job=$(ruby -ryaml -e 'puts YAML.load_stream(File.read(ARGV[0])).compact.find { |d| d["kind"] == "Job" && d["metadata"]["name"].start_with?("signoz-telemetrystore-migrator") }&.dig("metadata", "name")' "$CACHE/signoz-render.yaml")
  [[ -n $job ]] || die "render 裡沒有 migrator Job（telemetryStoreMigrator.enabled？）"
  log "SigNoz migrator（Job ${job}，$(collector_img)；容器依序同 Job：init containers → 主容器）"
  local -a steps=(); while IFS= read -r c; do steps+=("$c"); done < <(ruby -ryaml -e 'd = YAML.load_stream(File.read(ARGV[0])).compact.find { |x| x["kind"] == "Job" && x["metadata"]["name"] == ARGV[1] }
    s = d["spec"]["template"]["spec"]; (s["initContainers"].to_a + s["containers"]).each { |c| puts "#{c["name"]} #{c["image"]}" }' "$CACHE/signoz-render.yaml" "$job")
  for c in "${steps[@]}"; do
    read -r name img <<<"$c"
    args=$(render_env Job "$job" "$name" "migrator-$name")
    split_argv "$args"
    echo "  -- ${name}：${RR_EP[*]:-} ${RR_ARGV[*]:-}"
    docker run --rm --network "$CHNV_NET" "${LBL[@]}" --env-file "$CHNV_DIR/env/migrator-$name" ${RR_EP[@]+"${RR_EP[@]}"} "$img" ${RR_ARGV[@]+"${RR_ARGV[@]}"} > "$CHNV_DIR/migrate-$name.log" 2>&1 \
      || { tail -30 "$CHNV_DIR/migrate-$name.log"; die "migrator ${name} 失敗（完整紀錄 $CHNV_DIR/migrate-$name.log）"; }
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

# ---------------------------------------------------------------- ingest：OTLP → producer → Kafka → collector（render）→ ClickHouse
# listen_ports <容器>：該容器 network namespace 裡等待連入的 socket，每行「tcp|udp 位址:埠」。借 CH image 的 bash 讀 /proc/net/*
#   （collector image 沒有 shell）。TCP 取 LISTEN（0A）、UDP 取未連線（07）；排除 Docker 內建 DNS（127.0.0.11 的動態埠，每個容器都有）。
listen_ports() {
  docker run --rm --network "container:$1" "${LBL[@]}" --entrypoint bash "$CH_IMG" \
    -c 'for f in tcp tcp6 udp udp6; do sed "s/^/$f /" /proc/net/$f 2>/dev/null; done' \
    | ruby -ne '
      proto, _, local, _, st = $_.split
      next unless (proto.start_with?("tcp") && st == "0A") || (proto.start_with?("udp") && st == "07")
      a, p = local.split(":")
      ip = if a.size == 8 then [a].pack("H*").unpack("C4").reverse.join(".")
           elsif a =~ /\A0+\z/ then "::"
           elsif a == "00000000000000000000000001000000" then "::1"
           elsif a.start_with?("0000000000000000FFFF0000") then [a[-8..]].pack("H*").unpack("C4").reverse.join(".")
           else a end
      next if ip == "127.0.0.11"
      puts "#{proto.sub(/6\z/, "")} #{ip}:#{p.to_i(16)}"' | sort -u
}
stage_ingest() {
  need_work; render_signoz
  own chnv-kafka || die "測試 Kafka（chnv-kafka）不存在（先跑 up）"
  local img; img=$(collector_img)
  local gw_img; gw_img=$(ruby -ryaml -e 'puts YAML.load_file(ARGV[0]).dig("image", "collector")' "$REPO/otel-gateway-chart/values.yaml")

  log "producer（${gw_img}：otel-gateway-chart 的 kafka exporter 設定原樣，brokers 換成 ${KAFKA_HOST}:${KAFKA_PORT}）"
  rm_test chnv-producer
  mkdir -p "$CHNV_DIR/producer"
  helm template gw "$REPO/otel-gateway-chart" -n sre-signoz --set "kafka.brokers={${KAFKA_HOST}:${KAFKA_PORT}}" | ruby -ryaml -e '
    cm = YAML.load_stream(STDIN.read).compact.find { |d| d["kind"] == "ConfigMap" && d["metadata"]["name"] == "otel-gateway-config" } or abort "找不到 gateway ConfigMap"
    ex = YAML.load(cm["data"]["config.yaml"])["exporters"].select { |k, _| k.start_with?("kafka/") }
    abort "gateway 沒有 kafka/traces|logs|metrics exporter" unless %w[traces logs metrics].all? { |s| ex.key?("kafka/#{s}") }
    cfg = { "receivers" => { "otlp" => { "protocols" => { "http" => { "endpoint" => "0.0.0.0:4318" } } } },
            "exporters" => ex, "extensions" => { "health_check" => { "endpoint" => "0.0.0.0:13133" } },
            "service" => { "extensions" => ["health_check"],
                           "pipelines" => %w[traces logs metrics].to_h { |s| [s, { "receivers" => ["otlp"], "exporters" => ["kafka/#{s}"] }] } } }
    File.write(ARGV[0], YAML.dump(cfg))' "$CHNV_DIR/producer/config.yaml" || die "產生 producer 設定失敗"
  docker run -d --name chnv-producer --network "$CHNV_NET" --ip "$IP_PRODUCER" "${LBL[@]}" -p 127.0.0.1:14318:4318 \
    -v "$CHNV_DIR/producer:/conf:ro" "$gw_img" --config=/conf/config.yaml >/dev/null
  wait_for 60 "producer OTLP/HTTP" curl -s -o /dev/null -X POST -H 'Content-Type: application/json' -d '{}' http://127.0.0.1:14318/v1/traces

  log "otel collector（${img}，signoz-values.yaml 的 render：只收 Kafka、帳號 signoz）"
  rm_test chnv-collector
  local -a fields=(field.spec.nodeName=local "field.status.podIP=$IP_COLLECTOR" field.status.hostIP=127.0.0.1
                   field.metadata.name=chnv-collector field.metadata.uid=0 field.metadata.namespace=sre-signoz)
  local c args i
  local -a inits=(); while IFS= read -r c; do inits+=("$c"); done < <(ruby -ryaml -e 'd = YAML.load_stream(File.read(ARGV[0])).compact.find { |x| x["kind"] == "Deployment" && x["metadata"]["name"] == "signoz-otel-collector" } or abort
    d["spec"]["template"]["spec"]["initContainers"].to_a.each { |c| puts c["name"] }' "$CACHE/signoz-render.yaml")
  for c in ${inits[@]+"${inits[@]}"}; do   # init container（migrate sync check：migration 沒跑完 collector 不起）
    args=$(render_env Deployment signoz-otel-collector "$c" "collector-$c" "${fields[@]}")
    split_argv "$args"
    echo "  -- init ${c}：${RR_EP[*]:-} ${RR_ARGV[*]:-}"
    docker run --rm --network "$CHNV_NET" "${LBL[@]}" --env-file "$CHNV_DIR/env/collector-$c" ${RR_EP[@]+"${RR_EP[@]}"} "$img" ${RR_ARGV[@]+"${RR_ARGV[@]}"} > "$CHNV_DIR/collector-init-$c.log" 2>&1 \
      || { tail -20 "$CHNV_DIR/collector-init-$c.log"; die "collector init ${c} 失敗"; }
  done
  args=$(render_env Deployment signoz-otel-collector collector collector "${fields[@]}")
  split_argv "$args"; local -a cep=(${RR_EP[@]+"${RR_EP[@]}"}) cav=(${RR_ARGV[@]+"${RR_ARGV[@]}"})
  echo "  -- collector：${cep[*]:-} ${cav[*]:-}"
  docker run -d --name chnv-collector --network "$CHNV_NET" --ip "$IP_COLLECTOR" "${LBL[@]}" --env-file "$CHNV_DIR/env/collector" \
    -v "$CACHE/collector-conf:/conf:ro" ${cep[@]+"${cep[@]}"} "$img" ${cav[@]+"${cav[@]}"} >/dev/null
  wait_for 60 "collector health_check" docker run --rm --network "$CHNV_NET" "${LBL[@]}" --entrypoint bash "$CH_IMG" -c "exec 3<>/dev/tcp/${IP_COLLECTOR}/13133"
  local lp bad_ports; lp=$(listen_ports chnv-collector)
  bad_ports=$(grep -vE '^tcp (0\.0\.0\.0|::):(8888|13133)$|^tcp (127\.0\.0\.1|::1):(55679|1777)$' <<<"$lp" || true)
  [[ -n $lp ]] || die "讀不到 collector 的 socket 清單"
  [[ -z $bad_ports ]] && echo "  ✅ collector 只聽 8888／13133（zpages、pprof 只在 localhost）：$(tr '\n' ' ' <<<"$lp")" \
    || die "collector 開了預期外的埠：$(tr '\n' ' ' <<<"$bad_ports")（全部：$(tr '\n' ' ' <<<"$lp")）"

  # metrics 只看 otlp-sample.rb 送的 chnv_inflight：traces pipeline 的 spanmetrics 也會寫 samples_v4，看全表會在 metrics topic 沒被消費時誤判成功
  local cq="SELECT (SELECT count() FROM signoz_traces.signoz_index_v3), (SELECT count() FROM signoz_logs.logs_v2), (SELECT count() FROM signoz_metrics.samples_v4 WHERE metric_name = 'chnv_inflight')"
  local -a before=() after=() b a
  for i in 0 1; do before[$i]=$(chq "${CH_PODS[$i]}" "$cq"); done
  ruby "$HERE/otlp-sample.rb" http://127.0.0.1:14318 || die "送 OTLP 給 producer 失敗"
  # OTLP 回 200 只代表 producer 收下；要等三種信號經 Kafka、collector 在「兩個 replica」都真的變多（consumer group 加入約數秒＋batch＋Distributed 轉送）
  local ok=0 k bad
  for ((k = 0; k < 120; k++)); do
    bad=0
    for i in 0 1; do
      after[$i]=$(chq "${CH_PODS[$i]}" "$cq")
      read -r -a b <<<"${before[$i]}"; read -r -a a <<<"${after[$i]}"
      ((a[0] > b[0] && a[1] > b[1] && a[2] > b[2])) || bad=1
    done
    ((bad)) || { ok=1; break; }
    sleep 1
  done
  for i in 0 1; do echo "  ${CH_PODS[$i]}（spans logs chnv_inflight）：$(tr '\t' ' ' <<<"${before[$i]}") → $(tr '\t' ' ' <<<"${after[$i]}")"; done
  echo "  consumer groups：$(docker exec chnv-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "127.0.0.1:${KAFKA_PORT}" --describe --all-groups 2>/dev/null | awk 'NR>1 && $2 ~ /^signoz-/ {lag[$1] += $6} END {for (g in lag) printf "%s lag=%s ", g, lag[g]}')"
  docker logs chnv-producer 2>&1 | grep -iE '"level":"(error|warn)"|\terror\t|\twarn\t' | head -5 || true
  docker logs chnv-collector 2>&1 | grep -iE '"level":"(error|warn)"|\terror\t|\twarn\t' | grep -v 'TENANT_ID\|zPages span processor' | head -10 || true
  # OpAMP：最後生效的 --manager-config 必須是空值（flag 後者覆蓋前者），且 collector log 拿得到、裡面沒有 OpAMP 連線紀錄
  local mc="" x; for x in ${cav[@]+"${cav[@]}"}; do [[ $x == --manager-config=* ]] && mc=${x#--manager-config=}; done
  [[ -z $mc ]] || { echo "  ❌ collector 最後生效的 --manager-config＝${mc}（應為空）"; ok=0; }
  docker logs chnv-collector > "$CHNV_DIR/collector.log" 2>&1 || die "讀不到 collector 的 log"
  [[ -s $CHNV_DIR/collector.log ]] || die "collector 的 log 是空的，無法判斷 OpAMP"
  # signoz-otel-collector v0.166 service/service.go：manager config 為空 → opamp.NewSimpleClient（只在本機跑 collector、不連任何 server，
  # log「Starting simple client」）；不為空 → NewServerClient（component opamp-server-client，連 SigNoz :4320）。
  if grep -E 'opamp-server-client|Connected to the server|Failed to connect to the server|:4320' "$CHNV_DIR/collector.log" > "$CHNV_DIR/collector-opamp.log"; then
    echo "  ❌ collector 啟動了 OpAMP server client（應該已關閉）："; head -3 "$CHNV_DIR/collector-opamp.log"; ok=0
  elif ! grep -q '"msg":"Starting simple client"' "$CHNV_DIR/collector.log"; then
    echo "  ❌ collector log 找不到「Starting simple client」，無法確認 OpAMP 關閉"; ok=0
  elif [[ -z $mc ]]; then echo "  ✅ collector 沒有啟動 OpAMP（最後生效的 --manager-config 為空 → simple client，不連 :4320）"; fi
  ((ok)) || die "120 秒內 traces／logs／metrics 沒有全部經 Kafka 寫進兩個 replica，或 OpAMP 檢查沒過（見上）"
}

# ---------------------------------------------------------------- gateway：新 cluster 的 otel-gateway → Kafka → collector → ClickHouse
# 用 sre-internal-eks/otel-gateway-values.yaml 的 render（ConfigMap 的 collector 設定、Deployment 的 image／args）原樣跑，
# mmdb 用本機 GeoLite2（線上由 init container 從 S3 下載到同一路徑）。驗證允許名單、未來時間戳、client.address 防偽造、GeoIP。
GW_VALUES=$REPO/sre-internal-eks/otel-gateway-values.yaml
GEOIP_MMDB=${GEOIP_MMDB:-$HOME/Desktop/GeoLite2/GeoLite2-City.mmdb}   # 相對路徑在 stage 裡轉成絕對（docker -v 會把不含 / 的當成 named volume）
IP_GATEWAY=10.12.250.43
stage_gateway() {
  need_work
  own chnv-kafka || die "測試 Kafka（chnv-kafka）不存在（先跑 up）"
  own chnv-collector || die "collector（chnv-collector）沒在跑（先跑 ingest）"
  [[ -f $GEOIP_MMDB ]] || die "找不到 GeoLite2 mmdb：${GEOIP_MMDB}（用 GEOIP_MMDB=<檔> 指定）"
  local mmdb; mmdb="$(cd "$(dirname "$GEOIP_MMDB")" && pwd)/$(basename "$GEOIP_MMDB")"
  local d=$CHNV_DIR/gateway; rm -rf "$d"; mkdir -p "$d"
  helm template otel-gateway "$REPO/otel-gateway-chart" -n sre-signoz -f "$GW_VALUES" > "$d/render.yaml" || die "gateway render 失敗"
  local -a run=(); local x
  ruby -ryaml -e '
    docs = YAML.load_stream(File.read(ARGV[0])).compact
    cm = docs.find { |z| z["kind"] == "ConfigMap" && z["metadata"]["name"] == "otel-gateway-config" } or abort "render 沒有 gateway ConfigMap"
    dep = docs.find { |z| z["kind"] == "Deployment" && z["metadata"]["name"] == "otel-gateway" } or abort "render 沒有 gateway Deployment"
    c = dep["spec"]["template"]["spec"]["containers"].find { |z| z["name"] == "collector" } or abort "沒有 collector container"
    abort "gateway 的 mmdb 路徑不是 /geoip/GeoLite2-City.mmdb" unless cm["data"]["config.yaml"].include?("database_path: /geoip/GeoLite2-City.mmdb")
    File.write(File.join(ARGV[1], "config.yaml"), cm["data"]["config.yaml"])
    puts c["image"]; c["args"].each { |a| puts a }' "$d/render.yaml" "$d" > "$d/run.txt" || die "解析 gateway render 失敗"
  while IFS= read -r x; do run+=("$x"); done < "$d/run.txt"
  ((${#run[@]} >= 2)) || die "解析 gateway render 失敗（沒有 image／args）"
  log "otel-gateway（${run[0]}：otel-gateway-values.yaml 的 render，Kafka $(grep -m1 -A1 'brokers:' "$d/config.yaml" | tail -1 | sed 's/^[ -]*//')）"
  rm_test chnv-gateway
  docker run -d --name chnv-gateway --network "$CHNV_NET" --ip "$IP_GATEWAY" "${LBL[@]}" -p 127.0.0.1:24318:4318 \
    -v "$d:/conf:ro" -v "$mmdb:/geoip/GeoLite2-City.mmdb:ro" "${run[0]}" "${run[@]:1}" >/dev/null
  wait_for 60 "gateway OTLP/HTTP" curl -s -o /dev/null -X POST -H 'Content-Type: application/json' -d '{}' http://127.0.0.1:24318/v1/traces

  local id; id="g$(date +%s)"
  ruby "$HERE/gateway-probe.rb" http://127.0.0.1:24318 "$id" || die "送測試資料給 gateway 失敗"
  # 要進的四種（ok、nohdr、log、metric）在兩個 replica 都出現後，再多等 10 秒讓同批送出的「不該進」案例也有機會落地，才判定
  local pos="SELECT (SELECT count() FROM signoz_traces.signoz_index_v3 WHERE name IN ('chnv-gw-${id}-ok', 'chnv-gw-${id}-nohdr')), (SELECT count() FROM signoz_logs.logs_v2 WHERE body = 'chnv-gw-${id}-log'), (SELECT count() FROM signoz_metrics.samples_v4 WHERE metric_name = 'chnv_gw_${id}_ok')"
  local k i ok=0 r
  for ((k = 0; k < 120; k++)); do
    ok=1; for i in 0 1; do r=$(chq "${CH_PODS[$i]}" "$pos"); [[ $r == $'2\t1\t1' ]] || ok=0; done
    ((ok)) && break; sleep 1
  done
  ((ok)) || { docker logs chnv-gateway 2>&1 | tail -20; die "120 秒內「應該進」的案例沒有全部落地（最後一次：$(tr '\t' ' ' <<<"$r")）"; }
  sleep 10
  local fail=0 p q v
  # 每項：說明|SQL|期望值
  local -a checks=(
    "ok 的 client.address 取自 CDN header（不是 span 自帶的 1.1.1.1）|SELECT attributes_string['client.address'] FROM signoz_traces.signoz_index_v3 WHERE name = 'chnv-gw-${id}-ok'|8.8.8.8"
    "ok 的 geo.country_iso_code 由 GeoIP 查出（蓋掉自帶的 XX）|SELECT attributes_string['geo.country_iso_code'] FROM signoz_traces.signoz_index_v3 WHERE name = 'chnv-gw-${id}-ok'|US"
    # geo.country_name／geo.continent_name 是 geoip 原本就輸出、cleanup-geo 沒刪的（線上同一份設定也有），不算在內；經緯度是數值，在 attributes_number
    "ok 沒有 cleanup-geo 該刪的 geo 屬性（semconv 名與經緯度等）|SELECT countIf(k IN ('geo.country.iso_code', 'geo.region.iso_code', 'geo.continent.code', 'geo.continent_code', 'geo.location.lat', 'geo.location.lon', 'geo.postal_code', 'geo.timezone')) FROM signoz_traces.signoz_index_v3 ARRAY JOIN arrayConcat(mapKeys(attributes_string), mapKeys(attributes_number)) AS k WHERE name = 'chnv-gw-${id}-ok'|0"
    "nohdr 自帶的 client.address 被刪掉|SELECT mapContains(attributes_string, 'client.address') FROM signoz_traces.signoz_index_v3 WHERE name = 'chnv-gw-${id}-nohdr'|0"
    "nohdr 沒有 geo|SELECT mapContains(attributes_string, 'geo.country_iso_code') FROM signoz_traces.signoz_index_v3 WHERE name = 'chnv-gw-${id}-nohdr'|0"
    "不在允許名單的 service（chnv-probe）被擋|SELECT count() FROM signoz_traces.signoz_index_v3 WHERE name = 'chnv-gw-${id}-blocked'|0"
    "時間戳 +2h 的 span 被擋|SELECT count() FROM signoz_traces.signoz_index_v3 WHERE name = 'chnv-gw-${id}-future'|0"
    "log 的 geo.country_iso_code 由 GeoIP 查出|SELECT attributes_string['geo.country_iso_code'] FROM signoz_logs.logs_v2 WHERE body = 'chnv-gw-${id}-log'|US"
    "不在允許名單的 metric 被擋|SELECT count() FROM signoz_metrics.samples_v4 WHERE metric_name = 'chnv_gw_${id}_blocked'|0"
  )
  for i in 0 1; do
    p=${CH_PODS[$i]}
    for x in "${checks[@]}"; do
      IFS='|' read -r v q r <<<"$x"
      local got; got=$(chq "$p" "$q") || { echo "  ❌ ${p} 查詢失敗：${v}"; fail=1; continue; }
      if [[ $got == "$r" ]]; then echo "  ✅ ${p} ${v}"; else echo "  ❌ ${p} ${v}：得到「${got}」，應為「${r}」"; fail=1; fi
    done
  done
  docker logs chnv-gateway > "$d/gateway.log" 2>&1 || die "讀不到 gateway 的 log"
  # batch processor 的 deprecation 提示（0.167 起，舊 cluster 同版本也有）不算：要改 exporter-level batching 另案處理
  # console 格式：時間\t等級\t…（awk 讀檔失敗會非零 → 判失敗，不會當成沒錯誤）
  awk -F'\t' '($2 == "error" || $2 == "warn") && $0 !~ /The batch processor is deprecated/' "$d/gateway.log" > "$d/gateway-err.log" || die "分析 gateway log 失敗"
  if [[ -s $d/gateway-err.log ]]; then echo "  ❌ gateway log 有 error／warn："; head -5 "$d/gateway-err.log" | cut -c1-300; fail=1
  else echo "  ✅ gateway log 沒有 error／warn"; fi
  ((fail == 0)) || die "gateway 驗證沒過（見上）"
}

# ---------------------------------------------------------------- signoz：query-service 以只讀 signoz_query 連線
stage_signoz() {
  need_work; render_signoz
  local img; img=$(signoz_img)
  log "SigNoz（${img}，ClickHouse 帳號 signoz_query、SQLite）"
  rm_test signoz-0
  local smoke_rc=0
  rm -f "$CHNV_DIR/signoz-admin.json"   # 新容器＝新的 SQLite，舊的測試帳號不存在
  local args i; args=$(render_env StatefulSet signoz signoz signoz)
  split_argv "$args"
  # 帳號隔離：UI 容器只能拿到只讀 signoz_query 的密碼；signoz（DDL）的密碼不能出現在任何一個 env 值裡
  # （密碼由 ruby 自己讀 Secret 檔比對，不經指令列）
  ruby -rjson -rbase64 -e '
    pw = ->(n) { Base64.decode64(JSON.parse(File.read(File.join(ARGV[1], "clickhouse-#{n}.json")))["data"]["password"]) }
    env = File.readlines(ARGV[0], chomp: true).to_h { |l| l.split("=", 2) }
    abort "  ❌ UI 容器的 CLICKHOUSE_USER＝#{env["CLICKHOUSE_USER"]}（應為 signoz_query）" unless env["CLICKHOUSE_USER"] == "signoz_query"
    abort "  ❌ UI 容器的 CLICKHOUSE_PASSWORD 不是 signoz_query 的密碼" unless env["CLICKHOUSE_PASSWORD"] == pw.("signoz-query")
    bad = env.select { |_, v| v.include?(pw.("signoz")) }.keys
    abort "  ❌ UI 容器的 env 出現 signoz（DDL）帳號的密碼：#{bad.join(",")}" unless bad.empty?
    puts "  ✅ UI 容器的 ClickHouse 帳號是 signoz_query（DSN 由它組成），env 裡沒有 signoz（DDL）帳號的密碼"' \
    "$CHNV_DIR/env/signoz" "$CHNV_DIR/secrets" || die "UI 容器的帳號隔離不符"
  # docker 沒有 k8s 的「-c signoz」：容器名稱 signoz-0，stub 只接受 -c signoz
  docker run -d --name signoz-0 --hostname signoz-0 --network "$CHNV_NET" --ip "$IP_SIGNOZ" "${LBL[@]}" --env-file "$CHNV_DIR/env/signoz" \
    -v /var/lib/signoz -p 127.0.0.1:18080:8080 ${RR_EP[@]+"${RR_EP[@]}"} "$img" ${RR_ARGV[@]+"${RR_ARGV[@]}"} >/dev/null   # 匿名 volume 當 chart 的 PVC（SQLite）
  wait_for 120 "SigNoz /api/v1/health" curl -sf http://127.0.0.1:18080/api/v1/health
  local lp; lp=$(listen_ports signoz-0)
  grep -qE ':6060$' <<<"$lp" && { echo "  ❌ pprof（6060）還在聽：$(tr '\n' ' ' <<<"$lp")"; smoke_rc=1; } || echo "  ✅ pprof 沒開（LISTEN：$(tr '\n' ' ' <<<"$lp")）"
  # dashboard 不進 git（.gitignore）：有 CHNV_DASHBOARD 或本機有預設那份才測面板 SQL，沒有就明說跳過
  #   CHNV_DASHBOARD 可給多個檔案（冒號分隔），v1 匯出檔或 v2（/api/v2/dashboards/<id> 原樣）都可
  local dash; local -a dargs=()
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

# ---------------------------------------------------------------- bimodes：新 cluster values 的 export.sh 四種模式（export／partial／finalize／probe）
# 照 sre-internal-eks/bi-export-values.yaml 的 render 原樣執行（env、帳號 bi_export、CH Service 名稱都取自 render），
# 只把 S3_BASE_URL 換成本機 SeaweedFS（同一個主機名、path-style、每個案例一個前綴）。
# 切換日的流程：舊版（25.12，舊 cluster 的版本）匯 00–13 的 partial、新版（26.8）匯 13–23，兩邊寫到同一個前綴（＝線上 aws s3 sync 過來），
# 再由新版 finalize 寫 _SUCCESS。
BI_VALUES=$REPO/sre-internal-eks/bi-export-values.yaml
IP_BI=10.12.250.44 IP_BI_OLD=10.12.250.45 IP_BI_OLDCLI=10.12.250.46   # 新版匯出容器／舊版 ClickHouse／舊版匯出容器
stage_bimodes() {
  need_work
  own chnv-s3 || die "測試 S3（chnv-s3）不存在（先跑 up）"
  local d=$CHNV_DIR/bimodes; rm -rf "$d"; mkdir -p "$d"
  helm template bi-export "$REPO/bi-export-chart" -n sre-signoz -f "$BI_VALUES" > "$d/render.yaml" || die "bi-export render 失敗"
  local img
  img=$(ruby -ryaml -e '
    docs = YAML.load_stream(File.read(ARGV[0])).compact
    cm = docs.find { |z| z["kind"] == "ConfigMap" && z["metadata"]["name"] == "bi-traces-export-script" } or abort "render 沒有 script ConfigMap"
    cj = docs.find { |z| z["kind"] == "CronJob" } or abort "render 沒有 CronJob"
    c = cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]
    File.write(File.join(ARGV[1], "export.sh"), cm["data"]["export.sh"])
    env = c["env"].reject { |e| e["valueFrom"] }.map { |e| "#{e["name"]}=#{e["value"]}" }
    abort "render 的密碼不是取自 Secret" unless c["env"].any? { |e| e["name"] == "CLICKHOUSE_PASSWORD" && e.dig("valueFrom", "secretKeyRef", "name") }
    File.write(File.join(ARGV[1], "env.base"), env.join("\n") + "\n")
    puts c["image"]' "$d/render.yaml" "$d") || die "解析 bi-export render 失敗"
  [[ $img == "$CH_IMG" ]] || die "bi-export 的 image（${img}）跟 CHI（${CH_IMG}）不同"
  local pwenv; pwenv=$(envfile bi-export "CLICKHOUSE_PASSWORD=$(pw_of bi_export)")
  local run_id; run_id="bm$(date +%s)"
  local s3root="http://${BI_S3_HOST}:8333/signozformat-data/chnv-${run_id}"
  # 測試日期：台北的前天（在 27 天內、不是今天）；另一個完全沒資料的日期給「整小時 0 列」用
  local D D0; D=$(chq "${CH_PODS[0]}" "SELECT toString(toDate(now(), 'Asia/Taipei') - 2)"); D0=$(chq "${CH_PODS[0]}" "SELECT toString(toDate(now(), 'Asia/Taipei') - 20)")
  log "BI 匯出模式：D=${D}（每小時補 3 筆合成 span）、image ${img}、S3 前綴 chnv-${run_id}"
  # 合成資料：從現有的一筆 span 複製，改 timestamp／ts_bucket_start／name；另補一筆「現在」的讓 ingest 新鮮度檢查過
  local cols; cols=$(chq "${CH_PODS[0]}" "SELECT name FROM system.columns WHERE database = 'signoz_traces' AND table = 'signoz_index_v3' AND default_kind NOT IN ('MATERIALIZED', 'ALIAS') ORDER BY position FORMAT TSVRaw")
  mk_ins() {  # mk_ins <筆數> <timestamp 運算式（可用 n.number）>：印出 INSERT
    ruby -e '
      cols = STDIN.read.split("\n"); abort "讀不到欄位" if cols.empty?
      t = ARGV[1]; sel = cols.map { |c| q = "`#{c}`"
        case c when "timestamp" then "#{t} AS #{q}" when "ts_bucket_start" then "toUInt64(intDiv(toUnixTimestamp(#{t}), 1800) * 1800) AS #{q}"
               when "name" then "\x27chnv-bimodes\x27 AS #{q}" else "s.#{q} AS #{q}" end }
      puts "INSERT INTO signoz_traces.signoz_index_v3 (#{cols.map { |c| "`#{c}`" }.join(", ")}) SELECT #{sel.join(", ")} FROM (SELECT * FROM signoz_traces.signoz_index_v3 LIMIT 1) AS s CROSS JOIN numbers(#{ARGV[0]}) AS n"' "$1" "$2" <<< "$cols"
  }
  local ins
  ins=$(mk_ins 72 "toDateTime64(toDateTime('${D} 00:00:00', 'Asia/Taipei') + n.number * 1200 + 7, 9)") || die "組 INSERT 失敗"
  chq "${CH_PODS[0]}" "$ins" || die "寫入 ${D} 的合成 span 失敗"
  ins=$(mk_ins 1 "now64(9) - INTERVAL 5 SECOND") || die "組 INSERT 失敗"
  chq "${CH_PODS[0]}" "$ins" || die "寫入「現在」的合成 span 失敗"
  local cnt_day="SELECT count() FROM signoz_traces.signoz_index_v3 WHERE timestamp >= toDateTime64(toDateTime('${D} 00:00:00', 'Asia/Taipei'), 9) AND timestamp < toDateTime64(toDateTime('${D} 00:00:00', 'Asia/Taipei') + INTERVAL 1 DAY, 9)"
  local exp_total r k
  exp_total=$(chq "${CH_PODS[0]}" "$cnt_day")
  for ((k = 0; k < 30; k++)); do r=$(chq "${CH_PODS[1]}" "$cnt_day"); [[ $r == "$exp_total" ]] && break; sleep 1; done
  [[ $r == "$exp_total" ]] || die "合成 span 沒有複製到 ${CH_PODS[1]}（${r} vs ${exp_total}）"
  local h13 h0013 h1323
  h13=$(chq "${CH_PODS[0]}" "${cnt_day/AND timestamp </AND toHour(timestamp, 'Asia/Taipei') = 13 AND timestamp <}")
  h0013=$(chq "${CH_PODS[0]}" "${cnt_day/AND timestamp </AND toHour(timestamp, 'Asia/Taipei') <= 13 AND timestamp <}")
  h1323=$(chq "${CH_PODS[0]}" "${cnt_day/AND timestamp </AND toHour(timestamp, 'Asia/Taipei') >= 13 AND timestamp <}")
  [[ $(chq "${CH_PODS[0]}" "${cnt_day//${D}/${D0}}") == 0 ]] || die "${D0} 應該沒有資料（拿來測整小時 0 列）"

  # run_bi <案例> <image> <IP> <S3 前綴> [KEY=VALUE…]：照 render 的 env 執行 export.sh，log 存 $d/<案例>.log，回傳結束碼
  run_bi() {
    local c=$1 im=$2 ip=$3 base=$4; shift 4
    local -a ev=(); local x; for x in "$@"; do ev+=(-e "$x"); done
    docker run --rm --network "$CHNV_NET" --ip "$ip" "${LBL[@]}" --env-file "$d/env.base" --env-file "$pwenv" -e "S3_BASE_URL=${base}" "${ev[@]}" \
      -v "$d/export.sh:/scripts/export.sh:ro" "$im" bash /scripts/export.sh > "$d/$c.log" 2>&1
  }
  local fail=0
  ok() { echo "  ✅ $*"; }
  bad() { echo "  ❌ $*"; fail=1; }
  expect_rc() {  # expect_rc <說明> <期望結束碼> <案例> <其餘同 run_bi>：結束碼與期望相同才算過
    local desc=$1 want=$2 c=$3 rc=0; shift 3
    run_bi "$c" "$@" || rc=$?
    if [[ $rc == "$want" ]]; then ok "${desc}（結束碼 ${rc}）"; else bad "${desc}：結束碼 ${rc}，應為 ${want}"; tail -5 "$d/$c.log" | sed 's/^/      /'; fi
    return 0
  }
  mani() {  # mani <S3 檔 URL> [多一欄 part]：以 bi_export 讀 manifest → total_rows<TAB>小時數
    local st="export_date String, timezone String, total_rows UInt64, hour_rows Map(String, UInt64), exported_at String${2:+, part String}"
    as_user bi_export "${CH_PODS[0]}" "SELECT total_rows, length(hour_rows) FROM s3('$1', 'JSONEachRow', '${st}') SETTINGS use_hive_partitioning = 0"
  }
  nfiles() { as_user bi_export "${CH_PODS[0]}" "SELECT count() FROM s3('$1', 'One') SETTINGS use_hive_partitioning = 0"; }
  local B

  expect_rc "probe：寫入／讀回／列目錄／讀 signoz_index_v3" 0 probe "$img" "$IP_BI" "${s3root}/probe/traces" MODE=probe
  grep -q 'probe 通過' "$d/probe.log" || bad "probe 的 log 沒有「probe 通過」"

  B="${s3root}/normal/traces"
  expect_rc "export（平常的 CronJob 路徑）匯一整天" 0 normal "$img" "$IP_BI" "$B" "EXPORT_DATE=${D}"
  r=$(mani "${B}/dt=${D}/_SUCCESS"); [[ $r == "${exp_total}"$'\t'24 ]] && ok "export 的 _SUCCESS：${exp_total} 列、24 小時" || bad "export 的 _SUCCESS：「${r}」，應為 ${exp_total} 列、24 小時"
  r=$(nfiles "${B}/dt=${D}/hour=*/data.parquet"); [[ $r == 24 ]] && ok "export 寫了 24 個 data.parquet" || bad "export 的 data.parquet 個數：${r}"

  log "切換日流程：舊版 ${OLD_CH_IMG} partial 00–13（label old）＋新版 partial 13–23（label new）→ 新版 finalize"
  # 舊版 ClickHouse：單機、同結構的 signoz_index_v3、同一份 D 的資料；帳號用環境變數建（舊 cluster 也是 bi_export＋密碼）
  rm_test chnv-bi-old25
  docker run -d --name chnv-bi-old25 --network "$CHNV_NET" --ip "$IP_BI_OLD" "${LBL[@]}" --env-file "$pwenv" -e CLICKHOUSE_USER=bi_export \
    -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=0 "$OLD_CH_IMG" >/dev/null
  wait_for 60 "舊版 ClickHouse" docker exec chnv-bi-old25 clickhouse-client --user bi_export --password "$(pw_of bi_export)" -q "SELECT 1"
  chq "${CH_PODS[0]}" "SHOW CREATE TABLE signoz_traces.signoz_index_v3 FORMAT TSVRaw" > "$d/create.sql"
  ruby -e 's = File.read(ARGV[0]); s.sub!(/ENGINE = Replicated(\w*)MergeTree\([^)]*\)/, "ENGINE = \\1MergeTree")
           s.gsub!(/,?\s*storage_policy = \x27[^\x27]*\x27/, ""); s.sub!(/^TTL .*$/, ""); File.write(ARGV[0], s)' "$d/create.sql"
  local oq=(docker exec -i chnv-bi-old25 clickhouse-client --user bi_export --password "$(pw_of bi_export)")
  "${oq[@]}" -q "CREATE DATABASE IF NOT EXISTS signoz_traces" || die "舊版建 database 失敗"
  "${oq[@]}" --enable_json_type 1 --allow_experimental_json_type 1 --multiquery < "$d/create.sql" || die "舊版建不出 signoz_index_v3"
  chq "${CH_PODS[0]}" "SELECT * FROM signoz_traces.signoz_index_v3 FORMAT Native" | "${oq[@]}" --enable_json_type 1 -q "INSERT INTO signoz_traces.signoz_index_v3 FORMAT Native" \
    || die "資料匯入舊版失敗"
  B="${s3root}/cut/traces"
  expect_rc "舊版 partial 00–13（跳過 ingest 新鮮度）" 0 old-partial "$OLD_CH_IMG" "$IP_BI_OLDCLI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=00-13 PART_LABEL=old SKIP_INGEST_LAG_CHECK=1 CH_HOST=chnv-bi-old25
  r=$(mani "${B}/dt=${D}/_PARTIAL_old" part); [[ $r == "${h0013}"$'\t'14 ]] && ok "_PARTIAL_old：${h0013} 列、14 小時" || bad "_PARTIAL_old：「${r}」，應為 ${h0013} 列、14 小時"
  r=$(nfiles "${B}/dt=${D}/_SUCCESS*"); [[ $r == 0 ]] && ok "partial 沒有寫 _SUCCESS" || bad "partial 寫了 _SUCCESS（${r}）"
  expect_rc "只有舊的一半時 finalize 拒絕（缺 _PARTIAL_new）" 1 fin-half "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}" PART_LABELS=old,new
  grep -q '缺 _PARTIAL_new' "$d/fin-half.log" || bad "fin-half 的原因不對：$(grep FATAL "$d/fin-half.log")"
  expect_rc "partial 不能寫進已有 _SUCCESS 的日期（normal 案例已發布）" 2 pub "$img" "$IP_BI" "${s3root}/normal/traces" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=13-23 PART_LABEL=new
  r=$(nfiles "${s3root}/normal/traces/dt=${D}/hour=*/part-*"); [[ $r == 0 ]] && ok "被拒絕的 partial 沒有寫任何 part 檔" || bad "被拒絕的 partial 寫了 ${r} 個 part 檔"
  expect_rc "新版 partial 13–23" 0 new-partial "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=13-23 PART_LABEL=new
  expect_rc "finalize 不給 PART_LABELS" 2 fin-nolabels "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}"
  expect_rc "finalize 寫 _SUCCESS" 0 fin "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}" PART_LABELS=old,new
  r=$(mani "${B}/dt=${D}/_SUCCESS"); [[ $r == "$((h0013 + h1323))"$'\t'24 ]] && ok "finalize 的 _SUCCESS：$((h0013 + h1323)) 列（交界 hour=13 兩邊各 ${h13}，此測試兩邊同一份資料所以重複）、24 小時" \
    || bad "finalize 的 _SUCCESS：「${r}」，應為 $((h0013 + h1323)) 列、24 小時"
  r=$(nfiles "${B}/dt=${D}/hour=13/*.parquet"); [[ $r == 2 ]] && ok "交界 hour=13 有兩個 part 檔" || bad "hour=13 的檔數：${r}"
  # 殘留檔：hour=05 多一個 data.parquet（例如之前整天匯出失敗留下的）→ finalize 要拒絕
  as_user bi_export "${CH_PODS[0]}" "INSERT INTO FUNCTION s3('${B}/dt=${D}/hour=05/data.parquet', 'Parquet') SELECT number AS n FROM numbers(1) SETTINGS s3_truncate_on_insert = 1" > "$d/stray.out"
  expect_rc "有殘留檔時 finalize 拒絕" 1 fin-stray "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}" PART_LABELS=old,new
  grep -q '不在任何 _PARTIAL_ 裡' "$d/fin-stray.log" || bad "fin-stray 的原因不對：$(grep FATAL "$d/fin-stray.log")"
  # 複製不完整：part 檔的列數跟 _PARTIAL_ 不符
  B="${s3root}/cut2/traces"
  run_bi c2-old "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=00-13 PART_LABEL=old || bad "cut2 old partial 失敗"
  run_bi c2-new "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=14-23 PART_LABEL=new || bad "cut2 new partial 失敗"
  as_user bi_export "${CH_PODS[0]}" "INSERT INTO FUNCTION s3('${B}/dt=${D}/hour=07/part-old.parquet', 'Parquet') SELECT number AS n FROM numbers(1) SETTINGS s3_truncate_on_insert = 1" > "$d/trunc.out"
  expect_rc "part 檔列數與 _PARTIAL_ 不符時 finalize 拒絕" 1 fin-trunc "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}" PART_LABELS=old,new
  grep -q 'hour=07/part-old.parquet 有 1 列' "$d/fin-trunc.log" || bad "fin-trunc 的原因不對：$(grep FATAL "$d/fin-trunc.log")"
  # 多跑了一次不同 label 的 partial（new2 13–23）：每份自己都對得上，但 BI 會讀到兩份 → 要拒絕
  B="${s3root}/cut3/traces"
  run_bi c3-old "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=00-13 PART_LABEL=old || bad "cut3 old partial 失敗"
  run_bi c3-new "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=13-23 PART_LABEL=new || bad "cut3 new partial 失敗"
  run_bi c3-new2 "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=13-23 PART_LABEL=new2 || bad "cut3 new2 partial 失敗"
  expect_rc "多一份 label 不在名單的 partial 時 finalize 拒絕" 1 fin-extra "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}" PART_LABELS=old,new
  grep -q '_PARTIAL_new2 不在 PART_LABELS' "$d/fin-extra.log" || bad "fin-extra 的原因不對：$(grep FATAL "$d/fin-extra.log")"
  expect_rc "名單含 new2 時，new 與 new2 重疊太多 → finalize 拒絕" 1 fin-overlap "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}" PART_LABELS=old,new,new2
  grep -q '沒有剛好接上' "$d/fin-overlap.log" || bad "fin-overlap 的原因不對：$(grep FATAL "$d/fin-overlap.log")"
  # 小時有缺口：old 00–11、new 13–23（hour=12 沒人匯）
  B="${s3root}/cut4/traces"
  run_bi c4-old "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=00-11 PART_LABEL=old || bad "cut4 old partial 失敗"
  run_bi c4-new "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=13-23 PART_LABEL=new || bad "cut4 new partial 失敗"
  expect_rc "小時有缺口時 finalize 拒絕" 1 fin-gap "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}" PART_LABELS=old,new
  grep -q '沒有剛好接上' "$d/fin-gap.log" || bad "fin-gap 的原因不對：$(grep FATAL "$d/fin-gap.log")"
  # 檔名不是 partial 寫的（例如手動留的 _PARTIAL_old.bak）
  as_user bi_export "${CH_PODS[0]}" "INSERT INTO FUNCTION s3('${B}/dt=${D}/_PARTIAL_old.bak', 'JSONEachRow') SELECT 1 AS x SETTINGS s3_truncate_on_insert = 1" > "$d/bak.out"
  run_bi c4-old2 "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=00-12 PART_LABEL=old || bad "cut4 old 重跑失敗"
  expect_rc "有 _PARTIAL_old.bak 時 finalize 拒絕" 1 fin-bak "$img" "$IP_BI" "$B" MODE=finalize "EXPORT_DATE=${D}" PART_LABELS=old,new
  grep -q '_PARTIAL_old.bak 不是 partial 寫的檔名' "$d/fin-bak.log" || bad "fin-bak 的原因不對：$(grep FATAL "$d/fin-bak.log")"

  log "參數防呆"
  B="${s3root}/neg/traces"
  expect_rc "整天匯出不能跳過 ingest 新鮮度" 2 n1 "$img" "$IP_BI" "$B" "EXPORT_DATE=${D}" SKIP_INGEST_LAG_CHECK=1
  expect_rc "小時範圍顛倒" 2 n2 "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=13-05 PART_LABEL=old
  expect_rc "label 含大寫／符號" 2 n3 "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D}" EXPORT_HOURS=00-13 PART_LABEL=Old!
  expect_rc "partial 沒給日期" 2 n4 "$img" "$IP_BI" "$B" MODE=partial EXPORT_HOURS=00-13 PART_LABEL=old
  expect_rc "不認得的 MODE" 2 n5 "$img" "$IP_BI" "$B" MODE=merge "EXPORT_DATE=${D}"
  expect_rc "partial 範圍內整小時 0 列" 1 n6 "$img" "$IP_BI" "$B" MODE=partial "EXPORT_DATE=${D0}" EXPORT_HOURS=00-00 PART_LABEL=old HOUR_RETRIES=0
  grep -q '來源 0 列' "$d/n6.log" || bad "n6 的原因不是來源 0 列：$(grep -E 'FATAL|0 列' "$d/n6.log" | head -2)"
  rm_test chnv-bi-old25
  ((fail == 0)) || die "BI 匯出模式有檢查沒過（log 在 ${d}）"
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
  ingest) stage_ingest;; gateway) stage_gateway;; signoz) stage_signoz;; verify) stage_verify;; bi) stage_bi;; bimodes) stage_bimodes;; down) stage_down;;
  # 會繼續往下跑的 stage 用獨立程序執行：函式放在 || 左邊時 bash 會關掉它裡面的 set -e
  all) stage_prepare; stage_up; stage_migrate; stage_init_mv; stage_ingest
       rc=0; for st in gateway signoz verify bi bimodes; do bash "$CHNV_RUN" "$st" || rc=1; done; exit $rc;;
  *) sed -n 2,22p "$0"; exit 2;;
esac
