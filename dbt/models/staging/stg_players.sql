-- FINAL: 아직 백그라운드 머지가 안 끝나 player_id 가 여러 버전으로 남아 있어도
--        조회 시점에 updated_at 최신 행 하나만 보이게 함 (ReplacingMergeTree 실습 포인트)
select
    player_id,
    nickname,
    platform,
    country,
    level,
    created_at,
    toDate(created_at, '{{ var("report_tz") }}') as signup_date,
    updated_at
from {{ source('raw', 'players') }} final
