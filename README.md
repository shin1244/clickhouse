# ClickHouse 연습 환경

도커로 띄운 ClickHouse 24.12에 가짜 게임 로그(플레이어, 접속, 매치, 결제)를 넣어 연습하는 구성입니다.
데이터 생성 로직은 `ch-playground.zip`의 `dags/include/fake_game.py`에서 가져왔습니다.
원래는 PostgreSQL과 Airflow가 필요했는데, 여기서는 **CSV만 만들어서 ClickHouse가 직접 읽도록** 바꿨습니다.

```
scripts/gen_fake_game.py  ──CSV──▶  user_files/fake_game/*.csv
                                        │  (컨테이너의 /var/lib/clickhouse/user_files/ 와 같은 폴더)
                                        ▼
                      INSERT INTO ... SELECT ... FROM file('fake_game/events.csv')
                                        ▼
                         game_logs.events / game_logs.players
```

| 파일 | 내용 |
|---|---|
| `docker-compose.yml` | ClickHouse, dbt, Metabase, Airflow 컨테이너 |
| `docker/airflow/Dockerfile` | Airflow 3.4.0 이미지 (dbt 와 ClickHouse 클라이언트 포함) |
| `dags/game_daily_pipeline.py` | Airflow DAG: CSV 생성 → 적재 → dbt 를 매일 자동 실행 |
| `.env.example` | 비밀번호 설정 예시. 복사해서 `.env` 로 씀 (`.env` 는 GitHub 에 안 올라감) |
| `clickhouse/users.d/metabase.xml` | Metabase 용 ClickHouse 읽기 전용 계정 (비밀번호는 `.env` 에서 읽음) |
| `scripts/gen_fake_game.py` | 가짜 데이터 CSV 생성기 (Python 기본 라이브러리만 사용) |
| `sql/01_create_tables.sql` | 테이블 만들기 |
| `sql/02_load_csv.sql` | CSV를 테이블에 적재 (기존 데이터는 비우고 다시 넣음) |
| `sql/03_practice.sql` | 연습 쿼리 모음 |
| `docker/dbt/Dockerfile` | dbt 실행용 이미지 (Python 3.12 + dbt-core 1.12.8 + dbt-clickhouse 1.10.4) |
| `dbt/` | dbt 프로젝트 (ch-playground.zip 의 것을 game_logs 데이터용으로 연결) |

## 처음 세팅 (clone 받은 직후 한 번)

비밀번호는 저장소에 올리지 않고 `.env` 파일에 둡니다. 예시 파일을 복사해서 값을 정하세요.

```powershell
Copy-Item .env.example .env
```

`.env` 를 열어 `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_METABASE_PASSWORD` 를 원하는 값으로 바꾼 뒤 띄웁니다.
`.env` 가 없거나 값이 비어 있으면 `docker compose` 가 어떤 값이 빠졌는지 알려 주고 멈춥니다.

```powershell
docker compose up -d
```

그다음 순서: [데이터 넣기](#데이터-넣기-powershell-이-폴더에서) → [dbt](#dbt-날것--정제) → [Metabase](#metabase-시각화) → [Airflow](#airflow-자동화)

(Airflow 가 뜨면 첫 실행이 자동으로 돌아서 데이터 넣기와 dbt 까지 한 번에 끝납니다. 손으로 하는 과정은 원리를 익히는 용도)

## 접속

- 웹 SQL 콘솔: http://localhost:8123/play (오른쪽 위에 `.env` 의 `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD`)
  - 한 번에 **쿼리 하나씩** 실행됩니다. 여러 개를 붙여 넣으면 에러가 나요.
- 터미널 클라이언트:
  ```powershell
  docker exec -it clickhouse clickhouse-client
  ```
  컨테이너 안의 `clickhouse-client` 는 컨테이너 환경변수(`.env` 에서 넘어간 값)로 자동 로그인하므로 계정을 따로 안 써도 됩니다.

## 데이터 넣기 (PowerShell, 이 폴더에서)

1) CSV 만들기: 기본값은 30일치, 하루 신규 1000명이고 이벤트는 약 100만 건, 30초 정도 걸립니다.

```powershell
python scripts\gen_fake_game.py
```

옵션:

- `--days 7 --players-per-day 200`: 가볍게
- `--players-per-day 10000`: 이벤트 약 1000만 건 (몇 분 걸림)
- `--seed 42`: 매번 같은 데이터

2) SQL 파일을 컨테이너에 복사하고 실행합니다.

```powershell
docker cp .\sql clickhouse:/tmp/
```

```powershell
docker exec clickhouse clickhouse-client --queries-file /tmp/sql/01_create_tables.sql
```

```powershell
docker exec clickhouse clickhouse-client --queries-file /tmp/sql/02_load_csv.sql
```

마지막 명령이 `events 1030235`, `players 32700`처럼 건수를 출력하면 성공입니다.
데이터를 새로 만들고 싶으면 1)과 2)의 마지막 명령만 다시 실행하면 됩니다. `02_load_csv.sql`이 기존 데이터를 비우고 다시 넣습니다.

> PowerShell 5.1에서는 `< 파일` 리다이렉트가 안 되고, `Get-Content ... | docker exec -i ...`로 넘기면 한글이 깨집니다.
> 그래서 파일을 컨테이너에 복사한 뒤 `--queries-file`로 실행합니다.

## 테이블

**`game_logs.events`** (MergeTree, 약 100만 행)

| 컬럼 | 설명 |
|---|---|
| event_id, player_id | |
| event_type | `login` / `match_start` / `match_end` / `purchase` / `logout` |
| event_time | UTC. 한국 날짜로 자르려면 `toDate(event_time, 'Asia/Seoul')` |
| session_id | 한 번 접속(login~logout) 단위 |
| match_id | 매치 이벤트일 때만 |
| result, duration_sec, kills | `match_end`일 때만 |
| amount_krw | `purchase`일 때만 |

**`game_logs.players`** (ReplacingMergeTree, 약 3만 행): `player_id`, `nickname`, `platform`(mobile/pc/console), `country`, `level`, `created_at`, `updated_at`

가입 직후에는 자주 접속하고 일주일쯤 지나면 접속이 뜸해지도록 만들어서, 리텐션 곡선이 그럴듯하게 나옵니다.

## 연습해 볼 것

`sql/03_practice.sql`에 있습니다. 하나씩 `/play`에 붙여 넣어 보세요.

- CSV를 적재 없이 바로 조회하기: `SELECT * FROM file(...)`, `DESCRIBE file(...)`
- 일별 DAU, 매출, 국가별 집계, JOIN
- `retention()` 함수로 D1/D7 리텐션 구하기
- 압축률 보기: `system.parts`, `system.columns`
- `EXPLAIN indexes = 1`: ORDER BY 키로 읽을 블록이 얼마나 줄어드는지
- ReplacingMergeTree에서 `FINAL`과 `OPTIMIZE`로 중복이 정리되는 모습

## dbt (날것 → 정제)

dbt 는 PC 에 설치하지 않고 도커 이미지(`clickhouse-dbt:1.12.8`)로 실행합니다.
이미지에는 Python 과 dbt 만 들어 있고, SQL 은 `./dbt` 폴더를 실행할 때 연결해서 씁니다.
그래서 **SQL 을 고치면 바로 반영되고, 이미지는 dbt 버전을 바꿀 때만 다시 빌드**하면 됩니다.

```
game_logs.events / players        (날것, CSV 로 적재)
   ▼ dbt build
analytics_staging.stg_events / stg_players          (view: 정리만)
   ▼
analytics_marts.fct_player_daily                     (플레이어 × 날짜 요약, 증분)
analytics_marts.mart_daily_kpi / mart_retention_cohort (분석용 결과)
```

### 명령 (이 폴더에서)

`docker compose run --rm dbt` 뒤에 dbt 명령을 붙이면 됩니다. 실행이 끝나면 컨테이너는 알아서 지워집니다.

```powershell
docker compose run --rm dbt debug
```

```powershell
docker compose run --rm dbt build
```

| 명령 | 하는 일 |
|---|---|
| `... dbt debug` | ClickHouse 접속 확인 |
| `... dbt build` | 모델 생성과 테스트 전부 (의존성 순서대로) |
| `... dbt build --select mart_daily_kpi` | 이 모델만 |
| `... dbt build --select +mart_daily_kpi` | 이 모델과 그 앞단계 전부 |
| `... dbt compile` | ClickHouse 에 보낼 SQL 을 `dbt/target/compiled/` 에 출력만 (실행 안 함) |
| `... dbt test` | 테스트만 |

모델 연결 그래프 보기 (문서 사이트):

```powershell
docker compose run --rm dbt docs generate
```

```powershell
docker compose run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8580 --no-browser
```

http://localhost:8580 을 열고, 오른쪽 아래 그래프 아이콘을 누르면 모델 의존성이 보입니다. 끄려면 터미널에서 Ctrl+C.

### 모델 추가하기

1. `dbt/models/marts/` 에 `내모델.sql` 을 만들고 SELECT 만 씁니다. 다른 모델은 `{{ ref('stg_events') }}` 로 참조.
2. `docker compose run --rm dbt build --select 내모델`
3. `/play` 에서 `SELECT * FROM analytics_marts.내모델`

### 참고

- `dbt/target/`, `dbt/logs/` 는 dbt 가 실행할 때 만드는 폴더입니다. 지워도 다시 생깁니다.
- 실행할 때 "dbt v2 is available" 안내가 나오는데 무시해도 됩니다. 이 구성은 dbt Core v1(1.12.8)과 그에 맞는 ClickHouse 어댑터를 씁니다.
- dbt 버전을 바꾸려면 `docker/dbt/Dockerfile` 의 버전을 고치고 `docker compose --profile tools build dbt`.
- 날것 데이터 DB 는 `docker-compose.yml` 의 `DBT_SOURCE_DB` (기본 `game_logs`). 나중에 Airflow 파이프라인을 붙이면 `raw` 로 바꿉니다.

## Metabase (시각화)

http://localhost:3001 (Metabase v0.65.8.3, ClickHouse 드라이버 기본 포함)

`docker compose up -d` 하면 ClickHouse 와 같이 뜹니다. 첫 기동은 1분 정도 걸립니다.

```
game_logs ──dbt──▶ analytics_marts ──▶ Metabase (차트·대시보드)
```

### 처음 한 번: 초기 설정

1. http://localhost:3001 접속 → 관리자 계정(이름, 이메일, 비밀번호) 만들기
   - 이 계정은 Metabase 안에만 저장됩니다. 메일이 실제로 발송되지는 않습니다.
2. 데이터 추가 단계에서 **ClickHouse** 선택 후 입력:

   | 항목 | 값 |
   |---|---|
   | 호스트 | `clickhouse` (같은 compose 네트워크라 서비스 이름. `localhost` 아님) |
   | 포트 | `8123` |
   | 사용자 이름 | `metabase` (읽기 전용 계정) |
   | 비밀번호 | `.env` 의 `CLICKHOUSE_METABASE_PASSWORD` 값 |
   | 데이터베이스 | `analytics_marts analytics_staging game_logs` (공백으로 구분) |

   이 단계를 건너뛰었으면 나중에 오른쪽 위 톱니바퀴 → 관리자 설정 → 데이터베이스 → 추가.
3. 관리자 설정 → 지역화 → 보고서 시간대를 `Asia/Seoul` 로 (원본 시간이 UTC 라서)

읽기 전용 계정 `metabase` 는 `clickhouse/users.d/metabase.xml` 설정 파일로 정의돼 있어서 ClickHouse 가 뜰 때마다 자동으로 생깁니다.
`SELECT` 권한만 있어서 Metabase 에서 실수로 `DROP` 같은 쿼리가 나가도 막힙니다.

비밀번호를 바꾸려면 `.env` 의 `CLICKHOUSE_METABASE_PASSWORD` 를 고치고 `docker compose up -d` 로 ClickHouse 를 다시 띄운 뒤,
Metabase 관리자 설정 → 데이터베이스 → ClickHouse 에서도 같은 값으로 바꿔 줍니다 (Metabase 는 연결 정보를 자기 DB 에 저장해 두기 때문).

### 차트 만들기

- **빠르게 맛보기:** 왼쪽 메뉴 → 데이터 찾아보기 → 테이블 하나 선택 → **X-ray** 를 누르면 자동 대시보드가 생깁니다.
- **질문(차트) 하나:** 오른쪽 위 `+ 새로 만들기` → 질문 → `mart_daily_kpi` 선택 → 요약(예: `dau` 의 합계) 기준 `event_date` → 시각화에서 선 그래프
- **SQL 로:** `+ 새로 만들기` → SQL 쿼리 → 쿼리 작성 → 결과를 차트로
- **대시보드:** 질문을 저장할 때 대시보드에 추가. 대시보드 위에 날짜 필터를 하나 두고 여러 차트에 연결할 수 있음

추천 첫 대시보드: DAU·신규 추이(선), 일별 매출·ARPPU(막대), 코호트 리텐션(`mart_retention_cohort` 표 + 조건부 색상).

데이터를 새로 넣고 `dbt build` 를 다시 돌리면 대시보드는 새로고침만 하면 바뀐 숫자가 보입니다. Metabase 는 데이터를 복사해 두지 않고 볼 때마다 ClickHouse 에 쿼리를 보냅니다.

### 참고 (연습용으로 단순화한 부분)

- Metabase 설정(계정, 질문, 대시보드)은 내장 H2 파일 DB 에 저장되고, 그 파일은 Docker 볼륨 `metabase_data` 에 있습니다. 로그에 "H2 is not recommended for production" 경고가 나오는데 연습용으로는 괜찮습니다. 운영이라면 PostgreSQL 을 Metabase 설정 DB 로 씁니다.
- `MB_SESSION_SECRET_KEY`, `MB_ENCRYPTION_SECRET_KEY` 미설정 경고도 운영에서만 신경 쓰면 됩니다. 각각 로그인 세션 서명, 저장된 DB 비밀번호 암호화용입니다.

## Airflow (자동화)

http://localhost:8081 (Airflow 3.4.0, 로그인 없음. 로컬 실습용 설정)

지금까지 손으로 하던 "CSV 생성 → 적재 → dbt build" 를 `game_daily_pipeline` DAG 가 **매일 02:00(한국 시간)** 에 대신 합니다.

```
generate_csv  ┐                                         (scripts/gen_fake_game.py)
              ├→ load_to_clickhouse → dbt_build          (sql/02_load_csv.sql → dbt build --full-refresh)
create_tables ┘                                         (sql/01_create_tables.sql)
```

| 컨테이너 | 역할 |
|---|---|
| `airflow` | 웹 화면 + 스케줄러 + DAG 처리기 (`airflow standalone`). dbt 도 이 안에 설치돼 있어 BashOperator 로 바로 실행 |
| `airflow-db` | Airflow 가 실행 이력·상태를 저장하는 PostgreSQL (분석 데이터와 무관, PC 로 포트 안 엶) |

### 화면 사용법

- **바로 실행:** DAG 화면 오른쪽 위 ▶ (Trigger). 며칠치(`days`), 하루 가입자 수(`players_per_day`)를 바꿔서 돌릴 수 있음
- **결과 보기:** 그리드에서 실행 회차 × 태스크 칸 (초록 성공, 빨강 실패). 칸을 누르면 로그
- **실패하면:** 로그에서 원인 확인 → 고친 뒤 그 칸에서 Clear → 그 태스크부터 다시 실행
- **자동 실행 멈추기:** DAG 이름 옆 토글 끄기 (일시정지)
- **그래프 보기:** 태스크 연결도. 코드의 `>>` 를 보고 자동으로 그려짐

### DAG 고치기·추가하기

`dags/` 폴더의 파이썬 파일을 고치거나 새로 만들면 30초쯤 뒤 화면에 반영됩니다. 문법 오류가 있으면 화면 위쪽에 import 에러로 표시됩니다.
태스크 안에서 보이는 경로: `/opt/airflow/scripts`, `/opt/airflow/sql`, `/opt/airflow/dbt`, `/opt/airflow/user_files` (docker-compose.yml 의 volumes).

### 참고

- 이 DAG 는 날것을 30일치 **통째로 새로 만드는** 전체 갱신 방식이라 dbt 도 `--full-refresh` 로 돌립니다.
  빼면 최근 2일만 다시 계산하는 증분 모델(`fct_player_daily`)에 예전 데이터가 섞입니다.
- PC 나 Docker 가 꺼져 있던 02:00 회차는 건너뜁니다 (`catchup=False`). 켜진 뒤 다음 회차부터 정상.
- dbt 버전을 바꾸려면 `docker/airflow/Dockerfile` 수정 후 `docker compose build airflow`. 이미지 크기는 약 3.7GB 입니다.
- `.env` 의 `AIRFLOW_DB_PASSWORD` 는 처음 띄울 때 DB 에 저장되므로, 나중에 바꾸려면 `airflow-db` 볼륨을 지워야 합니다 (`.env.example` 주석 참고).

## docker-compose.yml 에서 바꾼 것

원래는 `./clickhouse_data:/var/lib/clickhouse`로 Windows 폴더를 데이터 디렉터리에 직접 연결했습니다.
그런데 Docker Desktop(WSL2)에서는 이 구성으로 INSERT하면 아래 에러가 나면서 **어떤 데이터도 저장되지 않습니다**.

```
filesystem error: in rename: Permission denied [".../tmp_insert_all_1_1_0/"] [".../all_1_1_0/"]
```

그래서 다음과 같이 바꿨습니다.

- 데이터 → Docker named volume `clickhouse_data` (컨테이너를 지워도 남고, `docker compose down -v`일 때만 삭제됨)
- `./user_files` → `/var/lib/clickhouse/user_files` (CSV를 주고받는 폴더만 Windows 폴더로 연결)

예전 `clickhouse_data` 폴더는 이제 쓰이지 않으니 지워도 됩니다.

처음부터 다시 하려면 아래 명령을 실행합니다. ClickHouse 데이터, Metabase 설정(계정, 대시보드), Airflow 실행 이력이 **모두** 지워집니다.

```powershell
docker compose down -v
```

```powershell
docker compose up -d
```
