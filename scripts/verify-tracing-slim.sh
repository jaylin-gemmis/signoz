#!/usr/bin/env bash
# 唯讀：前端埋點瘦身（2026-10-21 上線）的線上驗證。
#   HOURS=1（看最近幾小時）  ENV=prod（只看某環境；空 = 全部）  CMP_DAYS=1（第 5/6 項跟幾天前同時段比；7 = 上週同一天）
# 新版的判定：某次頁面載入的 boot span 帶 device.type（只有新版會送）。
# 注意 game.session_id 來自遊戲網址（後端發），重新整理不會變：同一個 session 可能前半是舊版、後半是新版，
# 所以 2/3 只看「該 session 第一顆新版 boot span 之後才結束」的 span（t0 = 那顆 boot span 的開始 = 頁面開始載入）。
set -u
NS=signoz
HOURS=${HOURS:-1}
ENV=${ENV:-}
CMP_DAYS=${CMP_DAYS:-1}
P=${P:-$(kubectl -n $NS get pods -l clickhouse.altinity.com/chi=signoz -o name | sed 's#pod/##' | head -1)}
CH=${CH:-"kubectl -n $NS exec $P -c clickhouse -- clickhouse-client"}
DB=${DB:-signoz_traces}
q() { echo; echo "=== $1"; $CH -q "$2" 2>&1; }

ENV_F=""
[[ -n "$ENV" ]] && ENV_F="AND resources_string['deployment.environment'] = '${ENV}'"
# 時間窗：now-HOURS ~ now；ts_bucket_start 多抓 1800 秒走主鍵
WIN="ts_bucket_start >= toUnixTimestamp(now()) - ${HOURS} * 3600 - 1800 AND timestamp >= now() - INTERVAL ${HOURS} HOUR ${ENV_F}"
# CMP_DAYS 天前同時段（對照組）
WIN_Y="ts_bucket_start >= toUnixTimestamp(now()) - ${CMP_DAYS} * 86400 - ${HOURS} * 3600 - 1800 AND ts_bucket_start <= toUnixTimestamp(now()) - ${CMP_DAYS} * 86400
       AND timestamp >= now() - INTERVAL ${CMP_DAYS} DAY - INTERVAL ${HOURS} HOUR AND timestamp < now() - INTERVAL ${CMP_DAYS} DAY ${ENV_F}"
# 新版頁面載入：session → t0。只認遊戲的 boot span（官網 RUM 也送 device.type，但沒有 game.session_id）
NEW_LOADS="(SELECT attributes_string['game.session_id'] AS sid, min(timestamp) AS t0 FROM ${DB}.signoz_index_v3
            WHERE ${WIN} AND startsWith(name, 'boot_') AND mapContains(attributes_string, 'device.type')
              AND attributes_string['game.session_id'] != '' GROUP BY sid)"
# 新版載入之後才結束的 span；create_url 是後端送的（本來就帶 game.timestamp/stage_order），排除
AFTER_T0="(SELECT name, timestamp, duration_nano, attributes_string, attributes_number, attributes_bool,
                  attributes_string['game.session_id'] AS sid
           FROM ${DB}.signoz_index_v3 WHERE ${WIN} AND name != 'create_url') AS s
          INNER JOIN ${NEW_LOADS} AS n ON s.sid = n.sid
          WHERE s.timestamp + toIntervalNanosecond(s.duration_nano) >= n.t0"
HAS="(k) -> (mapContains(attributes_string, k) OR mapContains(attributes_number, k) OR mapContains(attributes_bool, k))"

q "1. 新版普及率：帶裝置資訊的 session / 有 boot span 的 session" "
SELECT uniqExactIf(attributes_string['game.session_id'], mapContains(attributes_string, 'device.type')) AS new_sessions,
       uniqExact(attributes_string['game.session_id']) AS boot_sessions,
       round(new_sessions / boot_sessions * 100, 1) AS pct,
       countIf(mapContains(attributes_string, 'device.type')) AS device_spans,
       round(device_spans / new_sessions, 2) AS device_spans_per_session
FROM ${DB}.signoz_index_v3 WHERE ${WIN} AND startsWith(name, 'boot_') FORMAT PrettyCompactMonoBlock"
echo "   預期：pct ≈ 100；device_spans_per_session ≈ 1（略大於 1 = 同 session 重新整理過，正常）"

q "2. 新版頁面載入之後，還帶著『應該已刪除』key 的 span（預期全部 0）" "
WITH ${HAS} AS has
SELECT name,
       countIf(has('page.url'))               AS page_url,
       countIf(has('browser.language') AND NOT has('device.type')) AS browser_language,
       countIf(has('screen.width') AND NOT has('device.type'))     AS screen_width,
       countIf(has('game.timestamp'))         AS game_timestamp,
       countIf(has('game.time_since_init_ms')) AS time_since_init,
       countIf(has('game.stage_duration_ms')) AS stage_duration,
       countIf(has('game.total_duration_ms')) AS total_duration,
       countIf(has('game.stage_order'))       AS stage_order
FROM ${AFTER_T0}
GROUP BY name
HAVING page_url + browser_language + screen_width + game_timestamp + time_since_init + stage_duration + total_duration + stage_order > 0
ORDER BY name FORMAT PrettyCompactMonoBlock"
echo "   預期：沒有任何列（個位數可能是同一 session 同時開新舊兩個分頁）"

q "3. 新版 spin：spin.interval_ms 覆蓋率，以及跟 span 長度的差（預期 coverage=100、max_diff_ms ≤ 1）" "
SELECT count() AS spins,
       round(countIf(mapContains(attributes_number, 'spin.interval_ms')) / spins * 100, 1) AS coverage,
       maxIf(abs(attributes_number['spin.interval_ms'] - duration_nano / 1e6), mapContains(attributes_number, 'spin.interval_ms')) AS max_diff_ms
FROM ${AFTER_T0} AND s.name = 'spin' FORMAT PrettyCompactMonoBlock"

q "4. 新版 device.type 分佈（只看遊戲的 boot span）" "
SELECT attributes_string['device.type'] AS device_type,
       uniqExact(attributes_string['game.session_id']) AS sessions,
       round(avgIf(attributes_number['device.pixel_ratio'], mapContains(attributes_number, 'device.pixel_ratio')), 2) AS avg_dpr,
       round(countIf(mapContains(attributes_string, 'browser.user_agent')) / count() * 100, 1) AS ua_pct,
       round(countIf(mapContains(attributes_number, 'screen.width')) / count() * 100, 1) AS screen_pct
FROM ${DB}.signoz_index_v3
WHERE ${WIN} AND startsWith(name, 'boot_') AND mapContains(attributes_string, 'device.type')
GROUP BY device_type ORDER BY sessions DESC FORMAT PrettyCompactMonoBlock"
echo "   預期：只有 mobile/tablet/desktop；ua_pct = 100；screen_pct 接近 100"

q "5. 重要欄位覆蓋率：最近 vs ${CMP_DAYS} 天前同時段（掉下來就是誤刪）" "
WITH ${HAS} AS has
SELECT name, period, n,
       round(countIf_session / n * 100, 1) AS session_id_pct,
       round(countIf_op / n * 100, 1)      AS operator_pct,
       round(countIf_member / n * 100, 1)  AS member_pct,
       round(countIf_spin / n * 100, 1)    AS spin_attrs_pct,
       round(countIf_login / n * 100, 1)   AS login_done_pct
FROM (
  SELECT name, if(timestamp >= now() - INTERVAL ${HOURS} HOUR, '1_now', '2_compare') AS period, count() AS n,
         countIf(has('game.session_id')) AS countIf_session,
         countIf(has('game.operator_id') OR has('operator.id')) AS countIf_op,
         countIf(has('member.id') OR has('game.member_id')) AS countIf_member,
         countIf(has('spin.bet_amount') AND has('spin.seq') AND has('spin.currency')) AS countIf_spin,
         countIf(has('game.login_done')) AS countIf_login
  FROM ${DB}.signoz_index_v3
  WHERE ((${WIN}) OR (${WIN_Y}))
    AND name IN ('spin', 'init_to_login', 'init_to_startable', 'login_start_to_login_end', 'game_session', 'boot_html', 'create_url_to_init')
  GROUP BY name, period
) ORDER BY name, period FORMAT PrettyCompactMonoBlock"
echo "   spin_attrs_pct 只看 spin、login_done_pct 只看 init_to_startable；其他列的這兩欄本來就是 0"

q "6. MV 有沒有掉量：spin_stats_5m / session_funnel_5m 最近 vs ${CMP_DAYS} 天前同時段" "
SELECT 'spin_stats_5m' AS mv,
       countMergeIf(spin_count, time_bucket >= now() - INTERVAL ${HOURS} HOUR) AS now_cnt,
       countMergeIf(spin_count, time_bucket <  now() - INTERVAL ${HOURS} HOUR) AS compare_cnt
FROM ${DB}.spin_stats_5m
WHERE (time_bucket >= now() - INTERVAL ${HOURS} HOUR)
   OR (time_bucket >= now() - INTERVAL ${CMP_DAYS} DAY - INTERVAL ${HOURS} HOUR AND time_bucket < now() - INTERVAL ${CMP_DAYS} DAY)
UNION ALL
SELECT 'session_funnel_5m',
       countMergeIf(cnt, time_bucket >= now() - INTERVAL ${HOURS} HOUR),
       countMergeIf(cnt, time_bucket <  now() - INTERVAL ${HOURS} HOUR)
FROM ${DB}.session_funnel_5m
WHERE (time_bucket >= now() - INTERVAL ${HOURS} HOUR)
   OR (time_bucket >= now() - INTERVAL ${CMP_DAYS} DAY - INTERVAL ${HOURS} HOUR AND time_bucket < now() - INTERVAL ${CMP_DAYS} DAY)
FORMAT PrettyCompactMonoBlock"
echo "   預期：同量級（流量本身有日差，±20% 正常；掉到一半以下才要查）"
