"""가짜 게임 트래픽 CSV 생성기 (PostgreSQL / Airflow 없이 단독 실행).

ch-playground 의 dags/include/fake_game.py 시뮬레이션 로직을 그대로 옮기고,
결과를 PostgreSQL 대신 CSV 두 개로 씁니다.

    players.csv : player_id, nickname, platform, country, level, created_at, updated_at
    events.csv  : event_id, player_id, event_type, event_time, session_id, match_id,
                  result, duration_sec, kills, amount_krw

- 시간은 모두 UTC, 'YYYY-MM-DD HH:MM:SS.mmm' 형식
- 값이 없는 칸은 \\N (ClickHouse CSV 에서 NULL 로 읽힘)
- 기본 출력 위치는 user_files/fake_game/ 입니다.
  이 폴더는 컨테이너의 /var/lib/clickhouse/user_files/ 와 연결돼 있어서
  ClickHouse 에서 file('fake_game/events.csv') 로 바로 읽을 수 있습니다.

사용 예:
    python scripts/gen_fake_game.py                      # 30일, 하루 신규 1000명 (이벤트 약 100만 건)
    python scripts/gen_fake_game.py --days 7 --players-per-day 200   # 가볍게
    python scripts/gen_fake_game.py --seed 42            # 매번 같은 데이터
"""
from __future__ import annotations

import argparse
import csv
import math
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_OUT = PROJECT_DIR / "user_files" / "fake_game"

PLATFORMS = (["mobile", "pc", "console"], [0.6, 0.3, 0.1])
COUNTRIES = (["KR", "JP", "US", "TW", "DE", "BR"], [0.55, 0.15, 0.12, 0.08, 0.05, 0.05])
NICK_A = ["빠른", "졸린", "용감한", "배고픈", "수상한", "전설의", "조용한", "화난"]
NICK_B = ["펭귄", "고양이", "여우", "곰", "너구리", "판다", "수달", "햄스터"]
PRICES_KRW = ([1_100, 3_300, 5_500, 11_000, 33_000, 55_000], [30, 25, 20, 15, 7, 3])

PLAYER_HEADER = ["player_id", "nickname", "platform", "country", "level", "created_at", "updated_at"]
EVENT_HEADER = ["event_id", "player_id", "event_type", "event_time", "session_id", "match_id",
                "result", "duration_sec", "kills", "amount_krw"]
NULL = r"\N"
DAY = timedelta(days=1)

rng = random.Random()


@dataclass
class Player:
    player_id: int
    nickname: str
    platform: str
    country: str
    created_at: datetime
    updated_at: datetime
    level: int = 1
    skill: float = 0.5


def fmt(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


def new_uuid() -> uuid.UUID:
    # uuid4() 는 시드를 무시하므로 rng 로 만든 랜덤 비트를 씀 (--seed 재현용)
    return uuid.UUID(int=rng.getrandbits(128), version=4)


def daily_active_prob(age_days: float) -> float:
    # 가입 직후엔 높고(약 0.6) 일주일쯤 지나면 0.1 근처로 수렴 → 리텐션 곡선이 그럴듯해짐
    return 0.08 + 0.5 * math.exp(-age_days / 5.0)


def new_player(pid: int, start: datetime, end: datetime) -> Player:
    created = start + timedelta(seconds=rng.random() * (end - start).total_seconds())
    return Player(
        player_id=pid,
        nickname=f"{rng.choice(NICK_A)}{rng.choice(NICK_B)}{rng.randint(1, 9999)}",
        platform=rng.choices(*PLATFORMS)[0],
        country=rng.choices(*COUNTRIES)[0],
        created_at=created,
        updated_at=created,
        skill=rng.gauss(0.5, 0.1),
    )


def session_events(p: Player, t: datetime, until: datetime) -> tuple[list[list], int]:
    """한 세션(login → 매치 n판 → (가끔 결제) → logout)의 이벤트. until 이후 이벤트는 버림."""
    sid = new_uuid()
    ev = [[p.player_id, "login", t, sid, NULL, NULL, NULL, NULL, NULL]]
    t += timedelta(seconds=rng.randint(5, 90))

    finished = 0
    for _ in range(rng.choices([1, 2, 3, 4, 5, 6], [25, 25, 20, 15, 10, 5])[0]):
        mid = new_uuid()
        dur = rng.randint(300, 1500)
        ev.append([p.player_id, "match_start", t, sid, mid, NULL, NULL, NULL, NULL])
        t += timedelta(seconds=dur)
        win = rng.random() < min(0.85, max(0.15, p.skill))
        kills = max(0, int(rng.gauss(8 if win else 5, 3)))
        ev.append([p.player_id, "match_end", t, sid, mid, "win" if win else "lose", dur, kills, NULL])
        finished += 1
        t += timedelta(seconds=rng.randint(10, 120))

    if rng.random() < 0.04:
        ev.append([p.player_id, "purchase", t, sid, NULL, NULL, NULL, NULL, rng.choices(*PRICES_KRW)[0]])
        t += timedelta(seconds=rng.randint(5, 30))

    ev.append([p.player_id, "logout", t, sid, NULL, NULL, NULL, NULL, NULL])
    return [e for e in ev if e[2] <= until], finished


def generate(out_dir: Path, days: int, players_per_day: int, until: datetime) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    start = until - timedelta(days=days)
    roster: list[Player] = []
    next_pid = next_eid = 1
    n_events = n_sessions = 0

    with open(out_dir / "events.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(EVENT_HEADER)

        chunk_start = start
        while chunk_start < until:
            chunk_end = min(chunk_start + DAY, until)
            frac = (chunk_end - chunk_start) / DAY

            # 1) 신규 가입 (주말엔 30% 더)
            weekend = 1.3 if chunk_start.weekday() >= 5 else 1.0
            expected = players_per_day * frac * weekend
            n_new = int(expected) + (1 if rng.random() < expected - int(expected) else 0)
            newcomers = [new_player(next_pid + i, chunk_start, chunk_end) for i in range(n_new)]
            next_pid += n_new

            # 2) 이 구간에 접속하는 플레이어와 세션 시작 시각
            span = (chunk_end - chunk_start).total_seconds()
            sessions = [(p, p.created_at) for p in newcomers]  # 가입 직후 첫 접속
            for p in roster:
                age = (chunk_start - p.created_at) / DAY
                if rng.random() < 1 - (1 - daily_active_prob(age)) ** frac:
                    sessions.append((p, chunk_start + timedelta(seconds=rng.random() * span)))
            roster.extend(newcomers)

            # 3) 세션 → 이벤트, 2판 끝낼 때마다 레벨 +1
            events: list[list] = []
            for p, t in sessions:
                ev, finished = session_events(p, t, until)
                events.extend(ev)
                if finished >= 2 and ev:
                    p.level += finished // 2
                    p.updated_at = max(p.updated_at, ev[-1][2])
            events.sort(key=lambda e: e[2])

            for e in events:
                e[2] = fmt(e[2])
                w.writerow([next_eid, *e])
                next_eid += 1
            n_events += len(events)
            n_sessions += len(sessions)
            print(f"  {chunk_start:%Y-%m-%d}  신규 {n_new:>5,}명  세션 {len(sessions):>6,}  이벤트 {len(events):>8,}")
            chunk_start = chunk_end

    with open(out_dir / "players.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(PLAYER_HEADER)
        for p in roster:
            w.writerow([p.player_id, p.nickname, p.platform, p.country, p.level,
                        fmt(p.created_at), fmt(p.updated_at)])

    return {"players": len(roster), "sessions": n_sessions, "events": n_events}


def main() -> None:
    ap = argparse.ArgumentParser(description="가짜 게임 트래픽 CSV 생성기")
    ap.add_argument("--days", type=int, default=30, help="며칠치 데이터를 만들지 (기본 30)")
    ap.add_argument("--players-per-day", type=int, default=1000, help="하루 신규 가입자 수 (기본 1000)")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"출력 폴더 (기본 {DEFAULT_OUT})")
    ap.add_argument("--seed", type=int, help="같은 값을 주면 같은 데이터가 나옴")
    args = ap.parse_args()

    if args.seed is not None:
        rng.seed(args.seed)
    until = datetime.now(timezone.utc).replace(microsecond=0)

    print(f"생성: {args.days}일치, 하루 신규 {args.players_per_day:,}명 → {args.out}")
    stats = generate(args.out, args.days, args.players_per_day, until)
    print(f"완료: 플레이어 {stats['players']:,}명 / 세션 {stats['sessions']:,} / 이벤트 {stats['events']:,}건")
    for name in ("players.csv", "events.csv"):
        size = (args.out / name).stat().st_size
        print(f"  {name:12} {size / 1024 / 1024:8.1f} MB")


if __name__ == "__main__":
    main()
