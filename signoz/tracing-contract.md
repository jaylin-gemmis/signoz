# 前端埋點 ↔ SigNoz 消費契約（2026-09-14 盤點）

盤點範圍：`S5G-Utils/scripts/tracing-api.js`（702a2b6）、`signoz-tracing.js`、base 端 `TracingManager.ts`（99927 為例），
對照 SigNoz 端所有消費者：MV 1–7（`clickhouse-init-chart`）、Game Monitor / Error Handle Monitor / Legacy 三張 dashboard、alert rules（目前 0 條）。
前提：funnel API（`*-tracing-api.5gg.dev` / `funnel.figoogoo.com`）下架，只剩 SigNoz 一條路。

## 1. SigNoz 端真的在用的東西（改動時不可破壞）

Resource attributes：`service.name`（每款遊戲一個）、`deployment.environment`（dev/uat/stage/demo/prod）。
另有 collector 端補上的 `geo.country_iso_code` / `geo.region_name`，前端不用送。

| Span name | 誰用 |
|---|---|
| `create_url`（後端） | MV 7 → 漏斗第 0 列 |
| `create_url_to_init` | MV 6 進站；stage 可加進 MV 2 |
| `init_to_login`、`login_start_to_login_end`、`login_flow` | MV 2 / MV 6 / Login Time 圖 |
| `init_to_startable`（帶 `game.login_done`） | MV 2 / MV 6 可玩、s_playable |
| `startable_to_downloaded`、`resource_flow`、`init_to_playable` | MV 2 / Loading Stages / Legacy |
| `spin`（帶 `spin.seq`、`spin.bet_amount`、`spin.currency`） | MV 1 / MV 5 / MV 6 轉 1–10、Bet 圓餅 |
| `game_session` | 只有 Legacy 快照（trace 樹的根，保留無妨） |
| `boot_*`、`hd_swap`、`resource_postload`、`resource_waterfall` | 無 dashboard 消費，trace 檢視器手動看用；`resource_postload` 的 `game.postload_transfer_bytes` 有被 Postload Transfer Size 圖用 |

| Attribute | 誰用 |
|---|---|
| `game.session_id` | 所有 MV 的 uniq 鍵，整條流水線的唯一膠水 |
| `game.operator_id` | 所有 MV 的維度、Operator 變數 |
| `game.stage` | MV 2 / MV 3 的 stage 鍵 |
| `spin.seq`、`spin.bet_amount`、`spin.currency` | MV 6 / MV 1 |
| `game.login_done` | MV 6 s_playable |
| `member.id` | MV 5 unique_members、Players & Sessions 圖 |
| `game.id` | Error Handle Monitor |
| `game.preload_transfer_bytes`、`game.postload_transfer_bytes` | Transfer Size 兩張圖 |

## 2. 送了但沒人用（可刪）

- **重複身份欄**：`operator.id`、`game.member_id`、`game.game_id` 與 `game.operator_id` / `member.id` / `game.id` 重複。留後三個。
- **客端算好的時間欄**：`game.timestamp`、`game.time_since_init_ms`、`game.stage_duration_ms`、`game.stage_order`、`game.total_duration_ms`。
  span 本身就有 start/end，MV 2/3 已改用 `durationNano`；`stage_duration_ms` 只剩 Legacy 快照在讀，快照下架即可全刪。
  例外：spin 上的 `stage_duration_ms` 其實就是「距上一轉的間隔」，改名保留（見第 4 節）。
- **每個 span 都帶的瀏覽器欄**：`page.url`、`browser.language`、`screen.width`、`screen.height`。要留的話只掛在 `game_session` 一個 span 上就夠。
- **診斷欄**：`game.demo_mode`、`game.nav_type`、`game.login_state`、`game.login_result`、`game.startable_source`、`game.pack_*`、`game.playable_gated_by`、`game.clock_*`、`game.hd_swap_timeout`、`spin.bet_type`。
  目前零消費，但這些是「事後過濾髒資料」用的低基數 bool/enum，成本低，**建議保留 demo_mode / nav_type / login_state / startable_source / pack_ok**，其餘看前端要不要。

## 3. funnel API 下架後可整段拆掉的程式

`tracing-api.js`：`baseUrlMap`、`endpoints`、`funnelEvents`、`_preparePayload`（含 **auth_token**，SigNoz 完全不需要 token，拆掉後 utils 不再持有它）、
`_sendRequest` 的 fetch 與 callback 參數、`stageOrder`（只餵 `game.stage_order`）。
`gameInitAt / loginStartedAt / loginEndedAt / gameStartableAt / gameFullDownloadedAt / spinAt` 變成同步、純送 SigNoz。
base 端 `TracingManager.ts` 目前用 `tracingJS._loginResult = …`、`_startableResourceReady = …` 側傳，是為了不動 `xxxAt(callback)` 簽名；
相容包袱拿掉後可改成 `loginEndedAt({ result })`、`gameStartableAt({ resourceReady, demoMode })`。
注意 utils 與 base 分開部署，utils 新版要同時接受舊 callback 與新物件一個版本，再把舊路徑刪掉。

## 4. 為了「漏斗＋耗時」合併表要新增的（兩項，前端各一行）

1. 第一次 spin 時多送一個 stage span `startable_to_first_spin`：start = `game_startable` 時間戳、end = 該次 spin 時間戳，
   屬性同其他 stage span。SigNoz 端把它加進 MV 2 的 stage 清單即可，表格「第 1 轉」列就有 P50/P95。
2. spin span 把 `game.stage_duration_ms` 改名為 `spin.interval_ms`（距上一轉毫秒；seq=1 時 = 距 startable）。
   SigNoz 端新開一張 `spin_interval_5m`（quantileState by seq）給「第 2 轉以後」的列。
   兩者都只從新版上線日起有資料，沒有回填問題（舊資料本來就沒有）。

## 5. 順手的體積收益

每個 span 現在約 20 個屬性，第 2 節刪完約剩 10 個。spin 每小時約 100 萬筆，屬性砍半直接反映在 Kafka → ClickHouse 寫入量與 S3 冷層體積，
而且不需要動 collector。
