"""매일 가짜 게임 데이터를 새로 만들어 ClickHouse 에 넣고 dbt 로 정제하는 DAG.

    generate_csv  ┐
                  ├→ load_to_clickhouse → dbt_build
    create_tables ┘

    generate_csv       : scripts/gen_fake_game.py 로 CSV 생성 (user_files/fake_game/)
    create_tables      : sql/01_create_tables.sql (테이블이 없을 때만 만듦)
    load_to_clickhouse : sql/02_load_csv.sql (game_logs 를 비우고 CSV 를 다시 적재)
    dbt_build          : dbt build --full-refresh (analytics_staging / analytics_marts 전체 재계산 + 테스트)

- 매일 02:00 (한국 시간) 실행. 화면의 ▶ 버튼으로 바로 돌릴 수도 있고, 이때 일수·가입자 수를 바꿀 수 있음
- 매번 데이터를 전부 지우고 다시 넣는 "전체 갱신" 방식
- 자동 실행을 멈추려면 화면에서 DAG 토글을 끄면 됨 (일시정지)
"""
from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import BaseHook, Param, dag, task

# docker-compose.yml 에서 마운트한 경로들
SQL_DIR = Path("/opt/airflow/sql")
SCRIPTS_DIR = "/opt/airflow/scripts"
DBT_DIR = "/opt/airflow/dbt"
DBT_BIN = "/opt/dbt-venv/bin/dbt"  # docker/airflow/Dockerfile 에서 별도 venv 에 설치한 dbt


def _clickhouse():
    """Connection 'clickhouse_default' (docker-compose.yml 의 AIRFLOW_CONN_CLICKHOUSE_DEFAULT) 로 접속"""
    import clickhouse_connect

    c = BaseHook.get_connection("clickhouse_default")
    return clickhouse_connect.get_client(
        host=c.host, port=c.port or 8123, username=c.login, password=c.password or ""
    )


def _run_sql_file(name: str) -> list[tuple]:
    """sql/ 폴더의 파일을 문장 단위(';' + 줄바꿈)로 잘라 차례로 실행. SELECT 결과는 모아서 반환"""
    client = _clickhouse()
    text = (SQL_DIR / name).read_text(encoding="utf-8")
    rows: list[tuple] = []
    for stmt in text.split(";\n"):
        body = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--")).strip().rstrip(";")
        if not body:
            continue
        print(f"--- 실행: {body.splitlines()[0][:80]}")
        if body.upper().startswith("SELECT"):
            rows += client.query(body).result_rows
        else:
            client.command(body)
    return rows


@dag(
    dag_id="game_daily_pipeline",
    schedule="0 2 * * *",                                        # 매일 02:00 (cron: 분 시 일 월 요일)
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Seoul"),  # tz 를 줬으니 02:00 은 한국 시간
    catchup=False,                                               # 밀린 날짜를 몰아서 돌리지 않음
    max_active_runs=1,                                           # 동시에 한 번만 (같은 테이블을 지우고 넣으므로)
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    params={  # ▶ 로 수동 실행할 때 화면에서 바꿀 수 있는 값
        "days": Param(30, type="integer", minimum=1, maximum=180, description="며칠치 데이터를 만들지"),
        "players_per_day": Param(1000, type="integer", minimum=10, maximum=20000,
                                 description="하루 신규 가입자 수 (데이터 양을 좌우함)"),
    },
    tags=["clickhouse", "dbt", "practice"],
)
def game_daily_pipeline():

    # BashOperator: 셸 명령 실행. {{ params.days }} 는 실행 직전에 실제 값으로 바뀜
    generate_csv = BashOperator(
        task_id="generate_csv",
        bash_command=(
            f"python {SCRIPTS_DIR}/gen_fake_game.py "
            "--days {{ params.days }} --players-per-day {{ params.players_per_day }}"
        ),
    )

    # @task: 파이썬 함수 실행
    @task
    def create_tables() -> None:
        _run_sql_file("01_create_tables.sql")

    @task
    def load_to_clickhouse() -> dict:
        rows = _run_sql_file("02_load_csv.sql")   # 마지막 SELECT 가 테이블별 건수를 돌려줌
        counts = {table: int(n) for table, n in rows}
        print(f"적재 완료: {counts}")
        return counts                             # 반환값은 화면의 XCom 탭에서 볼 수 있음

    # --full-refresh: 이 DAG 는 날것(game_logs)을 30일치 통째로 새로 만들기 때문에,
    # 최근 2일만 다시 계산하는 증분 모델(fct_player_daily)도 전체를 다시 만들어야 옛 데이터가 안 섞임.
    # (날것이 계속 "추가"만 되는 실제 증분 파이프라인이라면 --full-refresh 를 빼는 게 맞음)
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build --full-refresh --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
        # dbt 실행 결과물(target/, logs/)은 컨테이너 안 /tmp 에 → 호스트의 dbt 폴더를 어지럽히지 않음
        env={"DBT_TARGET_PATH": "/tmp/dbt_target", "DBT_LOG_PATH": "/tmp/dbt_logs"},
        append_env=True,                          # CLICKHOUSE_* 같은 기존 환경변수도 유지
    )

    # 순서: CSV 생성과 테이블 준비를 동시에 → 둘 다 끝나면 적재 → dbt
    [generate_csv, create_tables()] >> load_to_clickhouse() >> dbt_build


game_daily_pipeline()
