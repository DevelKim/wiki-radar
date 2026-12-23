"""
wiki_edits_daily: 하루(UTC) 단위로 편집 이벤트를 Spark 로 중복 제거·집계하고 건수를 점검하는 DAG

- 처리 날짜 = Airflow 실행 날짜(logical date)를 UTC 로 바꾼 날짜. 코드에 날짜를 적지 않음
    - 예: logical date 2026-12-15T00:00:00+00:00 → event_time 2026-12-15 00:00 ~ 24:00 UTC 처리
- task 순서: count_source → spark_edits_hourly → check_counts
    1. count_source: DB 에서 그 날짜 원본 건수를 직접 셈 (edits_received 전체, edits 고유)
    2. spark_edits_hourly: spark/jobs/edits_hourly.py --start-date D --end-date D --fail-if-empty --verify
        - 입력 0건이면 아무것도 쓰지 않고 실패 (재시도 안 함), 이유를 로그에 남김
        - 결과: data/curated/edits_hourly/event_date=D/ 만 교체 → 다른 날짜 폴더는 그대로
    3. check_counts: Spark 건수 기록과 1번 원본 건수 대조, 어긋나면 실패 (재시도 안 함)
- 수집기·Consumer 는 계속 도는 실시간 프로세스라 DAG 밖에서 실행. 이 DAG 는 그 결과(DB)를 하루 단위로 처리
- 자동 실행 안 함 (schedule=None) → 날짜를 지정해 수동 실행
    - airflow dags trigger wiki_edits_daily --logical-date 2026-12-15T00:00:00+00:00
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

import edits_daily_lib as lib

default_args = {
    "owner": "wiki-radar",
    "retries": 2,                         # DB 접속 끊김 등 일시 오류만 재시도 (입력 0건·건수 불일치는 바로 실패)
    "retry_delay": timedelta(minutes=1),
}


def _day():
    ctx = get_current_context()
    try:
        day = lib.target_date(ctx.get("logical_date"))
    except ValueError as e:
        raise AirflowFailException(str(e)) from e
    print(f"logical_date={ctx.get('logical_date')} → 처리 날짜(UTC)={day.isoformat()}")
    return day


with DAG(
    dag_id="wiki_edits_daily",
    description="편집 이벤트 하루(UTC) 단위 Spark 중복 제거·문서별 1시간 집계 + 건수 점검",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,                    # Spark local 모드가 같은 컨테이너에서 동시에 여러 개 돌지 않도록
    default_args=default_args,
    tags=["wiki-radar", "spark"],
    doc_md=__doc__,
) as dag:

    @task
    def count_source() -> dict:
        day = _day()
        src = lib.count_source(day)
        print(f"DB 원본 건수: edits_received {src['received']:,} / edits(고유) {src['unique_events']:,}")
        return src

    @task(execution_timeout=timedelta(minutes=30))
    def spark_edits_hourly(src: dict) -> dict:
        day = _day()
        code = lib.run_spark(day, log=print)
        if code == lib.EXIT_EMPTY_INPUT:
            raise AirflowFailException(
                f"{day.isoformat()} (UTC) 입력 0건 → 실패 처리. 그 날짜 결과 폴더는 만들거나 바꾸지 않음 "
                f"(DB edits_received 해당 날짜 {src['received']}건)")
        if code != 0:
            raise RuntimeError(f"Spark 작업 실패 (종료 코드 {code}) → 재시도 대상")
        return lib.load_report(day)

    @task
    def check_counts(report: dict, src: dict) -> str:
        problems = lib.check_counts(report, src)
        line = lib.summary_line(report, src)
        print(line)
        if problems:
            for p in problems:
                print("불일치: " + p)
            raise AirflowFailException(f"건수 점검 실패 {len(problems)}건: " + "; ".join(problems))
        print("건수 점검 통과")
        return line

    src = count_source()
    report = spark_edits_hourly(src)
    check_counts(report, src)
