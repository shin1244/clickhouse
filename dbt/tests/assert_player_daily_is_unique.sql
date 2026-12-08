-- 증분 모델에서 같은 (날짜, 플레이어)가 두 번 들어가면 실패. insert_overwrite 가 제대로 도는지 확인용.
select event_date, player_id, count() as n
from {{ ref('fct_player_daily') }}
group by event_date, player_id
having n > 1
