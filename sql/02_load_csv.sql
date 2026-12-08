-- CSV → 테이블 적재
-- file('경로') 의 경로는 컨테이너의 /var/lib/clickhouse/user_files/ 기준입니다.
-- (호스트의 프로젝트 폴더\user_files\ 와 같은 폴더)
--
-- 다시 넣을 때는 먼저 비우세요. 안 그러면 같은 행이 한 번 더 들어갑니다.
TRUNCATE TABLE IF EXISTS game_logs.events;
TRUNCATE TABLE IF EXISTS game_logs.players;

INSERT INTO game_logs.players (player_id, nickname, platform, country, level, created_at, updated_at)
SELECT player_id, nickname, platform, country, level, created_at, updated_at
FROM file('fake_game/players.csv', 'CSVWithNames');

INSERT INTO game_logs.events (event_id, player_id, event_type, event_time, session_id, match_id,
                              result, duration_sec, kills, amount_krw)
SELECT event_id, player_id, event_type, event_time, session_id, match_id,
       result, duration_sec, kills, amount_krw
FROM file('fake_game/events.csv', 'CSVWithNames');

-- 잘 들어갔는지
SELECT 'players' AS t, count() AS rows FROM game_logs.players
UNION ALL
SELECT 'events', count() FROM game_logs.events;
