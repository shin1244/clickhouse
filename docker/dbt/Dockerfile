# dbt 실행용 이미지: Python + dbt-core + dbt-clickhouse 만 들어 있음.
# dbt 프로젝트(SQL, yml)는 이미지에 넣지 않고 실행할 때 ./dbt 폴더를 마운트합니다.
# → SQL 을 고칠 때마다 이미지를 다시 빌드할 필요 없음. dbt 버전을 바꿀 때만 다시 빌드.
FROM python:3.12-slim

ARG DBT_CORE_VERSION=1.12.8
ARG DBT_CLICKHOUSE_VERSION=1.10.4

# git: dbt debug 점검 항목이고, dbt deps 로 외부 패키지(dbt_utils 등)를 받을 때 필요
RUN apt-get update \
 && apt-get install -y --no-install-recommends git \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
        "dbt-core==${DBT_CORE_VERSION}" \
        "dbt-clickhouse==${DBT_CLICKHOUSE_VERSION}"

# ./dbt 폴더가 여기에 마운트됨. profiles.yml 도 같은 폴더에서 찾음
WORKDIR /usr/app
ENV DBT_PROFILES_DIR=/usr/app

# `docker compose run --rm dbt build` 처럼 dbt 뒤의 명령만 넘기면 되게 함
ENTRYPOINT ["dbt"]
CMD ["--help"]
