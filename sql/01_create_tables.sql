-- 가짜 게임 데이터용 테이블 (ch-playground 의 clickhouse_raw.sql 을 game_logs DB 용으로 옮김)
-- 여러 번 실행해도 안전합니다 (IF NOT EXISTS).

CREATE DATABASE IF NOT EXISTS game_logs;

-- 이벤트 로그: 추가만 되는 데이터 → 기본 MergeTree
-- ORDER BY 가 곧 "정렬 + 희소 인덱스". 날짜별 집계가 많으니 날짜를 맨 앞에 둠.
CREATE TABLE IF NOT EXISTS game_logs.events
(
    event_id     UInt64,
    player_id    UInt64,
    event_type   LowCardinality(String),          -- login / match_start / match_end / purchase / logout
    event_time   DateTime64(3, 'UTC'),
    session_id   UUID,
    match_id     Nullable(UUID),                  -- match_start / match_end 일 때만
    result       LowCardinality(Nullable(String)),-- match_end 일 때 win / lose
    duration_sec Nullable(UInt32),                -- match_end 일 때
    kills        Nullable(UInt16),                -- match_end 일 때
    amount_krw   Nullable(UInt32),                -- purchase 일 때
    _loaded_at   DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (toDate(event_time), event_type, player_id, event_id);

-- 플레이어: 원본에서 UPDATE 되는 데이터 → ReplacingMergeTree
-- 같은 player_id 가 여러 번 들어와도 백그라운드 머지 때 updated_at 이 가장 큰 행만 남김.
-- 머지 전에도 정확히 보려면 SELECT ... FINAL
CREATE TABLE IF NOT EXISTS game_logs.players
(
    player_id  UInt64,
    nickname   String,
    platform   LowCardinality(String),
    country    LowCardinality(String),
    level      UInt32,
    created_at DateTime64(3, 'UTC'),
    updated_at DateTime64(3, 'UTC'),
    _loaded_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY player_id;
