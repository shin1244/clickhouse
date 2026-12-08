# Airflow 이미지 = 공식 Airflow + dbt(별도 venv) + ClickHouse 파이썬 클라이언트
#
# "방법 1": dbt 를 Airflow 컨테이너 안에 같이 설치해서 BashOperator 로 바로 실행.
# dbt 는 Airflow 와 라이브러리(protobuf, jinja 등)가 자주 충돌하므로 /opt/dbt-venv 라는
# 별도 가상환경에 설치하고, DAG 에서는 /opt/dbt-venv/bin/dbt 경로로 부릅니다.
ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}

ARG AIRFLOW_VERSION
ARG DBT_CORE_VERSION=1.12.8
ARG DBT_CLICKHOUSE_VERSION=1.10.4

USER root
RUN python -m venv /opt/dbt-venv \
 && PIP_USER=false /opt/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core==${DBT_CORE_VERSION}" \
      "dbt-clickhouse==${DBT_CLICKHOUSE_VERSION}" \
 && chown -R airflow:0 /opt/dbt-venv
USER airflow

# Airflow 쪽 추가 패키지. apache-airflow 버전을 같이 적어야 pip 가 Airflow 를 멋대로 바꾸지 않음
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "clickhouse-connect==1.14.0"
