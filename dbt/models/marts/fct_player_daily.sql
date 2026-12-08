-- 플레이어 × 날짜 하루 요약. 증분 모델.
--
-- insert_overwrite: 새로 계산한 결과에 들어 있는 파티션(= 날짜)만 통째로 갈아끼움 (ClickHouse REPLACE PARTITION)
--   → 매번 최근 N일만 다시 계산해도 중복 없이 정확함. 과거 파티션은 건드리지 않음.
{{
  config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by='event_date',
    order_by='(event_date, player_id)',
    engine='MergeTree()'
  )
}}

select
    event_date,
    player_id,
    uniqExact(session_id)                              as sessions,
    countIf(event_type = 'match_end')                  as matches,
    countIf(result = 'win')                            as wins,
    sumIf(duration_sec, event_type = 'match_end')      as play_seconds,
    sumIf(kills, event_type = 'match_end')             as kills,
    sum(amount_krw)                                    as revenue_krw
from {{ ref('stg_events') }}
{% if is_incremental() %}
where event_date >= (select max(event_date) - {{ var('incremental_lookback_days') }} from {{ this }})
{% endif %}
group by event_date, player_id
