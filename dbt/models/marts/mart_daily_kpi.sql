-- 일별 핵심 지표: DAU, 신규 가입, 매치 수, 승률, 매출, 결제 유저, ARPPU
{{ config(order_by='event_date') }}

with daily as (
    select
        event_date,
        count()                        as dau,
        sum(sessions)                  as sessions,
        sum(matches)                   as matches,
        sum(wins)                      as wins,
        sum(play_seconds)              as play_seconds,
        -- 주의(ClickHouse 특징): 같은 SELECT 안의 별칭이 컬럼명보다 우선합니다.
        -- `sum(revenue_krw) as revenue_krw` 로 쓰면 countIf 안의 revenue_krw 도
        -- 별칭(sum)을 가리켜 "집계 안에 집계" 에러가 납니다. 그래서 이름을 다르게 둠.
        countIf(revenue_krw > 0)       as paying_users,
        sum(revenue_krw)               as revenue_sum
    from {{ ref('fct_player_daily') }}
    group by event_date
),

signups as (
    select signup_date as event_date, count() as new_players
    from {{ ref('stg_players') }}
    group by signup_date
)

select
    d.event_date                                            as event_date,
    d.dau                                                   as dau,
    s.new_players                                           as new_players,
    d.sessions                                              as sessions,
    d.matches                                               as matches,
    round(if(d.matches = 0, 0, d.wins / d.matches), 3)      as win_rate,
    round(d.play_seconds / d.dau / 60, 1)                   as avg_play_minutes,
    d.revenue_sum                                           as revenue_krw,
    d.paying_users                                          as paying_users,
    round(if(d.paying_users = 0, 0, d.revenue_sum / d.paying_users)) as arppu_krw
from daily as d
left join signups as s on s.event_date = d.event_date
