"""
wiki_edits_daily DAG 에서 쓰는 함수 모음 (Airflow 없이 import·테스트 가능)

- 날짜 변환: Airflow logical date → 처리 날짜 (UTC 날짜)
- 원본 건수 조회: PostgreSQL edits_received·edits 에서 그 날짜 건수를 직접 셈 (Spark 결과와 대조용)
- Spark 명령 생성·실행: spark/jobs/edits_hourly.py 를 하위 프로세스로 실행, 출력은 그대로 task 로그로 보냄
- 건수 점검: Spark 건수 기록(JSON)과 원본 건수를 비교해 어긋난 항목 목록을 돌려줌
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

PROJECT_DIR = Path(os.environ.get("WIKI_RADAR_DIR", Path(__file__).resolve().parents[2]))
SPARK_JOB = "spark/jobs/edits_hourly.py"
REPORT_DIR = "logs/spark_reports"
EXIT_EMPTY_INPUT = 3   # edits_hourly.py 의 입력 0건 종료 코드

# 처리 날짜 [start, end) 의 원본 건수. 날짜 경계는 timestamptz 로 비교 → event_time(UTC) 기준
SOURCE_COUNT_SQL = """
select (select count(*) from edits_received where event_time >= %(lo)s and event_time < %(hi)s) as received,
       (select count(*) from edits where event_time >= %(lo)s and event_time < %(hi)s) as unique_events
"""


def target_date(logical_date: datetime | None) -> date:
    """logical date 를 UTC 로 바꾼 날짜 = 처리 날짜. 날짜 없이 실행된 경우 오류"""
    if logical_date is None:
        raise ValueError("logical date 없음 → Trigger 할 때 날짜를 지정해야 함 (예: 2026-12-15T00:00:00+00:00)")
    if logical_date.tzinfo is None:
        raise ValueError(f"logical date 에 시간대 없음: {logical_date!r}")
    return logical_date.astimezone(timezone.utc).date()


def day_bounds(day: date) -> tuple[datetime, datetime]:
    lo = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    return lo, lo + timedelta(days=1)


def count_source(day: date) -> dict:
    """원본 건수 (Spark 를 거치지 않고 DB 에서 직접 셈). 접속 정보는 환경 변수, 비밀번호는 로그에 안 남김"""
    import psycopg2  # Airflow postgres provider 에 포함

    lo, hi = day_bounds(day)
    conn = psycopg2.connect(
        host=os.environ.get("PG_HOST", "localhost"), port=int(os.environ.get("PG_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "wiki_radar"), user=os.environ.get("POSTGRES_USER", "wiki"),
        password=os.environ.get("POSTGRES_PASSWORD"), connect_timeout=10,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(SOURCE_COUNT_SQL, {"lo": lo, "hi": hi})
            received, unique_events = cur.fetchone()
    finally:
        conn.close()
    return {"date": day.isoformat(), "received": int(received), "unique_events": int(unique_events)}


def report_path(day: date) -> Path:
    return PROJECT_DIR / REPORT_DIR / f"edits_hourly_{day.isoformat()}.json"


def spark_command(day: date, python: str | None = None) -> list[str]:
    """처리 날짜 하루만 처리. 날짜는 인자 목록으로 넘김 (셸을 거치지 않음 → 주입 위험 없음)"""
    d = day.isoformat()
    return [python or sys.executable, SPARK_JOB,
            "--start-date", d, "--end-date", d,
            "--fail-if-empty", "--verify",
            "--report", str(report_path(day).relative_to(PROJECT_DIR))]


def run_spark(day: date, log=print) -> int:
    """Spark 작업 실행 → 종료 코드. 출력은 한 줄씩 log 로 넘김 (Airflow task 로그에 남음)"""
    rp = report_path(day)
    if rp.exists():
        rp.unlink()   # 이전 실행 기록이 남아 점검 task 가 옛 값을 읽지 않도록
    cmd = spark_command(day)
    log("실행: " + " ".join(cmd))
    proc = subprocess.Popen(cmd, cwd=PROJECT_DIR, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, encoding="utf-8", errors="replace")
    assert proc.stdout is not None
    for line in proc.stdout:
        line = line.rstrip()
        if line and not is_noise(line):
            log(line)
    return proc.wait()


NOISE = ("WARNING: Using incubator modules", ":: ", "\tconfs:", "\tfound ", "\t---", "\t|", "\t:: ",
         "Ivy Default Cache", "The jars for the packages", "Setting default log level",
         "To adjust logging level", "Using Spark's default log4j")


def is_noise(line: str) -> bool:
    """Spark·Ivy 시작 메시지는 task 로그에서 뺌 (오류·경고는 남김)"""
    return line.startswith(NOISE)


def load_report(day: date) -> dict:
    rp = report_path(day)
    if not rp.exists():
        raise FileNotFoundError(f"Spark 건수 기록 없음: {rp}")
    return json.loads(rp.read_text(encoding="utf-8"))


def check_counts(report: dict, source: dict) -> list[str]:
    """어긋난 항목 목록 (비어 있으면 통과)"""
    problems = []

    def need(ok: bool, msg: str):
        if not ok:
            problems.append(msg)

    need(report.get("range") == [source["date"], source["date"]],
         f"처리 범위 불일치: Spark {report.get('range')} / 기대 {source['date']}")
    need(report["input"] == source["received"],
         f"입력 건수 불일치: Spark {report['input']} / DB edits_received {source['received']}")
    need(report["deduped"] == source["unique_events"],
         f"중복 제거 후 건수 불일치: Spark {report['deduped']} / DB edits {source['unique_events']}")
    need(report["deduped"] <= report["input"],
         f"중복 제거 후 건수가 입력보다 많음: {report['deduped']} > {report['input']}")
    need(report["agg_rows"] > 0, "집계 결과 0행")
    need(report["agg_edits_sum"] == report["agg_input"],
         f"집계 편집 수 합계 {report['agg_edits_sum']} ≠ 집계 대상 {report['agg_input']}")
    need(report["stored_rows"] == report["agg_rows"],
         f"저장된 행 {report['stored_rows']} ≠ 집계 행 {report['agg_rows']}")
    need(report.get("dates") == [source["date"]],
         f"저장된 날짜 폴더가 처리 날짜와 다름: {report.get('dates')}")
    v = report.get("verify")
    need(v is not None and v["mismatch_rows"] == 0,
         f"DB 집계와 불일치: {v['mismatch_rows'] if v else '검증 결과 없음'}")
    return problems


def summary_line(report: dict, source: dict) -> str:
    return (f"{source['date']} 입력 {report['input']:,} / 중복 제거 후 {report['deduped']:,} / "
            f"집계 대상 {report['agg_input']:,} / 집계 행 {report['agg_rows']:,} "
            f"(DB 원본 {source['received']:,} / 고유 {source['unique_events']:,})")
