-- 이벤트 로그 정리: 리포트 기준 날짜 컬럼 추가, 결제 금액 NULL → 0
select
    event_id,
    player_id,
    event_type,
    event_time,
    toDate(event_time, '{{ var("report_tz") }}') as event_date,
    session_id,
    match_id,
    result,
    duration_sec,
    kills,
    coalesce(amount_krw, 0) as amount_krw
from {{ source('raw', 'events') }}
