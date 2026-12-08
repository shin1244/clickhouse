-- 가입일 코호트별 D1 / D3 / D7 / D14 리텐션
--
-- ClickHouse 전용 집계 함수 retention(cond1, cond2, ...) 사용:
--   결과 배열 r 에서 r[1] = cond1 만족 여부, r[k] = cond1 AND condk 만족 여부.
--   여기선 cond1 = "가입한 날 접속", condk = "가입 후 N일째 접속".
{{ config(order_by='cohort_date') }}

with per_player as (
    select
        p.player_id                                  as player_id,
        p.signup_date                                as cohort_date,
        retention(
            a.event_date = p.signup_date,
            a.event_date = p.signup_date + 1,
            a.event_date = p.signup_date + 3,
            a.event_date = p.signup_date + 7,
            a.event_date = p.signup_date + 14
        )                                            as r
    from {{ ref('fct_player_daily') }} as a
    inner join {{ ref('stg_players') }} as p on p.player_id = a.player_id
    group by p.player_id, p.signup_date
),

last_day as (
    select max(event_date) as d from {{ ref('fct_player_daily') }}
)

select
    cohort_date,
    sum(r[1])                                                        as cohort_size,
    -- 아직 N일이 안 지난 코호트는 NULL (0% 로 보이면 헷갈리니까)
    if(cohort_date + 1  <= (select d from last_day), round(sum(r[2]) / sum(r[1]), 3), null) as d1_rate,
    if(cohort_date + 3  <= (select d from last_day), round(sum(r[3]) / sum(r[1]), 3), null) as d3_rate,
    if(cohort_date + 7  <= (select d from last_day), round(sum(r[4]) / sum(r[1]), 3), null) as d7_rate,
    if(cohort_date + 14 <= (select d from last_day), round(sum(r[5]) / sum(r[1]), 3), null) as d14_rate
from per_player
group by cohort_date
