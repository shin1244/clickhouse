-- 적재한 데이터로 해볼 만한 쿼리들. http://localhost:8123/play 에 하나씩 붙여 넣어 실행해 보세요.

-- 0) 적재 전에 CSV 를 그냥 들여다보기 (테이블 없이도 SELECT 가능)
DESCRIBE file('fake_game/events.csv', 'CSVWithNames');                 -- 타입 자동 추론 결과
SELECT * FROM file('fake_game/events.csv', 'CSVWithNames') LIMIT 10;

-- 1) 일별 DAU / 매치 수 / 매출 (한국 시간 기준으로 하루를 자름)
SELECT toDate(event_time, 'Asia/Seoul') AS d,
       uniqExact(player_id)              AS dau,
       countIf(event_type = 'match_end') AS matches,
       sum(amount_krw)                   AS revenue
FROM game_logs.events
GROUP BY d
ORDER BY d DESC;

-- 2) 이벤트 종류별 건수
SELECT event_type, count() AS cnt
FROM game_logs.events
GROUP BY event_type
ORDER BY cnt DESC;

-- 3) 국가 × 플랫폼별 결제 (JOIN)
SELECT p.country, p.platform,
       countIf(e.event_type = 'purchase') AS purchases,
       sum(e.amount_krw)                  AS revenue
FROM game_logs.events AS e
INNER JOIN game_logs.players AS p USING (player_id)
GROUP BY p.country, p.platform
ORDER BY revenue DESC;

-- 4) 승률 상위 플레이어 (20판 이상)
SELECT player_id,
       countIf(result = 'win')      AS wins,
       count()                      AS games,
       round(wins / games, 3)       AS win_rate,
       round(avg(kills), 1)         AS avg_kills
FROM game_logs.events
WHERE event_type = 'match_end'
GROUP BY player_id
HAVING games >= 20
ORDER BY win_rate DESC, games DESC
LIMIT 20;

-- 5) 가입일 코호트별 D1 / D7 리텐션 (ClickHouse 전용 retention() 함수)
SELECT cohort,
       count()                                 AS players,
       round(sum(r[2]) / count(), 3)           AS d1,
       round(sum(r[3]) / count(), 3)           AS d7
FROM
(
    SELECT e.player_id,
           toDate(p.created_at, 'Asia/Seoul') AS cohort,
           retention(toDate(e.event_time, 'Asia/Seoul') = cohort,
                     toDate(e.event_time, 'Asia/Seoul') = cohort + 1,
                     toDate(e.event_time, 'Asia/Seoul') = cohort + 7) AS r
    FROM game_logs.events AS e
    INNER JOIN game_logs.players AS p USING (player_id)
    WHERE e.event_type = 'login'
    GROUP BY e.player_id, cohort
)
GROUP BY cohort
ORDER BY cohort;

-- 6) 압축률 보기 (컬럼형 DB 의 장점)
SELECT table,
       formatReadableSize(sum(data_compressed_bytes))   AS compressed,
       formatReadableSize(sum(data_uncompressed_bytes)) AS raw_size,
       round(sum(data_uncompressed_bytes) / sum(data_compressed_bytes), 1) AS ratio,
       sum(rows)                                        AS rows
FROM system.parts
WHERE active AND database = 'game_logs'
GROUP BY table;

-- 7) 컬럼별 압축률
SELECT name, type,
       formatReadableSize(data_compressed_bytes)   AS compressed,
       formatReadableSize(data_uncompressed_bytes) AS raw_size
FROM system.columns
WHERE database = 'game_logs' AND table = 'events'
ORDER BY data_compressed_bytes DESC;

-- 8) ORDER BY(=인덱스)가 효과 있는지: 날짜 조건이 있으면 읽는 블록(granule, 기본 8192행)이 확 줄어듦
--    결과의 "Granules: 7/127" 처럼 전체 중 몇 개만 읽는지 보세요.
--    WHERE 를 player_id = 1 로 바꾸면 ORDER BY 의 세 번째 키라 대부분(예: 93/127) 읽고,
--    키에 아예 없는 session_id 로 거르면 전부(127/127) 읽습니다. → ORDER BY 순서가 성능을 좌우함
EXPLAIN indexes = 1
SELECT count() FROM game_logs.events
WHERE toDate(event_time) = today() - 1;

-- 9) ReplacingMergeTree 중복 정리 체험
--    레벨업한 플레이어 1번의 새 버전을 한 줄 더 넣어 봄
INSERT INTO game_logs.players (player_id, nickname, platform, country, level, created_at, updated_at)
SELECT player_id, nickname, platform, country, level + 10, created_at, now64(3)
FROM game_logs.players FINAL WHERE player_id = 1;

SELECT * FROM game_logs.players WHERE player_id = 1;          -- 머지 전: 2줄
SELECT * FROM game_logs.players FINAL WHERE player_id = 1;    -- FINAL: 최신 1줄만
OPTIMIZE TABLE game_logs.players FINAL;                       -- 강제 머지
SELECT * FROM game_logs.players WHERE player_id = 1;          -- 이제 1줄
