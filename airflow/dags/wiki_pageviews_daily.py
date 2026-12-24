"""
wiki_pageviews_daily: 하루(UTC) 단위로 시간별 조회수 파일을 받아 PostgreSQL 에 적재하고 건수를 점검하는 DAG

- 처리 날짜 = Airflow 실행 날짜(logical date)를 UTC 로 바꾼 날짜 (wiki_edits_daily 와 같은 규칙)
    - 예: logical date 2026-12-15T00:00:00+00:00 → hour_start 2026-12-15 00:00 ~ 23:00 UTC 의 24시간
    - 원본 파일 이름 기준: pageviews-20261215-010000.gz ~ pageviews-20261216-000000.gz
- task 순서: fetch_pageviews → load_pageviews → check_pageviews
    1. fetch_pageviews: 24시간 원본 파일 확보 (data/raw/pageviews 에 없는 시간만 받음, 수집기 코드 재사용)
        - 아직 공개 안 된 시간이 있으면 실패 (재시도 안 함). 조회수 파일은 2~3시간 늦게 공개됨
    2. load_pageviews: 시간마다 한 트랜잭션으로 그 시간 행 삭제 → 다시 넣기 (다시 실행해도 행 수 그대로)
    3. check_pageviews: 24시간 모두 있음, 시간마다 행 > 0, DB 행 수·조회수 = 원본 파일에서 센 값
- 자동 실행 안 함 (schedule=None) → 날짜를 지정해 수동 실행
    - airflow dags trigger wiki_pageviews_daily --logical-date 2026-12-15T00:00:00+00:00
"""

from __future__ import annotations

import sys
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import DAG, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

import edits_daily_lib as lib

sys.path.insert(0, str(lib.PROJECT_DIR / "loader"))
import load_pageviews as lp  # noqa: E402

DATA_DIR = lib.PROJECT_DIR / "data"

default_args = {
    "owner": "wiki-radar",
    "retries": 2,                         # 네트워크·DB 일시 오류만 재시도 (공개 전·건수 불일치는 바로 실패)
    "retry_delay": timedelta(minutes=2),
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
    dag_id="wiki_pageviews_daily",
    description="시간별 조회수 하루(UTC) 단위 받기·PostgreSQL 적재 + 건수 점검",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["wiki-radar", "pageviews"],
    doc_md=__doc__,
) as dag:

    @task(execution_timeout=timedelta(minutes=60))
    def fetch_pageviews() -> int:
        day = _day()
        try:
            return lp.fetch_day(day, DATA_DIR, lp.cp.DEFAULT_BASE_URL, log_fn=print)
        except lp.NotReady as e:
            raise AirflowFailException(f"{day.isoformat()} (UTC) 조회수 파일 준비 안 됨 → 실패 처리. {e}. "
                                       "조회수 파일은 2~3시간 늦게 공개됨 → 공개 후 Clear 로 다시 실행") from e

    @task(execution_timeout=timedelta(minutes=30))
    def load_pageviews(fetched: int) -> list[dict]:
        day = _day()
        results = lp.load_day(day, DATA_DIR, lp.DEFAULT_MIN_VIEWS, log_fn=print)
        return [asdict(r) for r in results]

    @task
    def check_pageviews(results: list[dict]) -> dict:
        day = _day()
        expected = {r["hour_start"]: lp.HourResult(**r) for r in results}
        _, conn = lp.connect()
        try:
            rows, problems = lp.check_day(conn, day, expected)
        finally:
            conn.close()
        summary = lp.summarize(day, rows)
        t = lp.totals(list(expected.values()))
        print(lp.to_markdown(summary, t))
        if problems:
            for p in problems:
                print("불일치: " + p)
            raise AirflowFailException(f"조회수 건수 점검 실패 {len(problems)}건: " + "; ".join(problems[:5]))
        print("건수 점검 통과")
        return {**summary, **t}

    check_pageviews(load_pageviews(fetch_pageviews()))
