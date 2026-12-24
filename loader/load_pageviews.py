"""
시간별 조회수 적재: data/raw/pageviews (수집기 저장 파일) → PostgreSQL pageviews_hourly

- 하루(UTC) 단위 처리: hour_start 가 그 날짜 00:00 ~ 23:00 인 24시간
    - 조회수 파일 이름 기준으로는 당일 010000 ~ 다음 날 000000 파일 24개
- 처리 순서 (시간마다)
    1. 원본 파일 확인: data/raw/pageviews/date=D/hour=HH.jsonl.gz 가 없으면 수집기(fetch_hour)로 받음
        - 아직 공개 안 된 시간(HTTP 404)이 있으면 오류 → 그 날짜는 아직 처리할 수 없음
    2. 문서별로 데스크톱(ko)·모바일(ko.m) 조회수를 합침 → 합계가 --min-views(기본 2) 이상인 문서만 적재
        - 조회수 1 인 문서가 행의 약 76% → 다 넣으면 하루 약 270MB. 걸러진 수는 적재 기록에 남김
    3. 한 트랜잭션으로 그 시간 행 삭제 → COPY 로 새로 넣기 → 적재 기록(pageviews_load_log) 갱신
        - 같은 날짜를 다시 돌려도 행이 늘지 않음, 중간에 실패하면 그 시간은 이전 상태 그대로
- 접속 정보는 .env 또는 환경 변수 (비밀번호는 로그에 남기지 않음)
- psycopg(3) 또는 psycopg2 중 설치된 것 사용 (PC 가상환경은 psycopg, Airflow 이미지는 psycopg2)

실행 예:
    python loader/load_pageviews.py --date 2026-12-15             # 받기 + 적재 + 점검
    python loader/load_pageviews.py --date 2026-12-15 --no-fetch  # 이미 받은 파일만 적재
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import logging
import os
import sys
import time
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector"))
sys.path.insert(0, str(ROOT / "consumer"))

import collect_pageviews as cp  # noqa: E402  (다운로드·필터·경로 규칙 재사용)

log = logging.getLogger("load_pageviews")

WIKI = "kowiki"   # 수집기 대상 도메인(ko, ko.m) = 한국어 위키백과
SCHEMA_SQL = ROOT / "db" / "init" / "002_pageviews.sql"
HOUR = timedelta(hours=1)
DEFAULT_MIN_VIEWS = 2


class NotReady(Exception):
    """처리 날짜의 조회수 파일이 아직 공개되지 않음"""


@dataclass
class HourResult:
    hour_start: str
    source_file: str
    raw_rows: int       # 원본 저장 줄 수 (ko + ko.m)
    pages_all: int      # 합친 뒤 전체 문서 수
    views_all: int      # 전체 조회수
    pages: int          # 적재한 문서 수 (min_views 이상) = 적재 행 수
    views_sum: int      # 적재한 조회수


# ---------------------------------------------------------------------------
# 날짜·파일
# ---------------------------------------------------------------------------
def day_hours(day: date) -> list[datetime]:
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    return [start + i * HOUR for i in range(24)]


def raw_path(data_dir: Path, hour_start: datetime) -> Path:
    return cp.partition(data_dir / "raw" / "pageviews", hour_start, ".jsonl.gz")


def ensure_file(data_dir: Path, hour_start: datetime, base_url: str, retries: int = 3,
                timeout: float = 60) -> bool:
    """원본 파일이 없으면 받음. 새로 받았으면 True. 공개 전이면 NotReady"""
    if raw_path(data_dir, hour_start).exists():
        return False
    url = cp.file_url(base_url, hour_start)
    for attempt in range(1, retries + 1):
        try:
            st = cp.fetch_hour(url, hour_start, data_dir, timeout)
            log.info("받음 %s saved=%d rejected=%d size=%.1fMB", cp.file_name(hour_start), st.saved,
                     st.rejected, st.bytes / 1024 / 1024)
            return True
        except cp.NotPublished as e:
            raise NotReady(f"아직 공개 안 됨: {cp.file_name(hour_start)}") from e
        except Exception as e:  # 네트워크 오류 등 → 재시도
            log.warning("받기 실패 %s (%d/%d): %s", cp.file_name(hour_start), attempt, retries, e)
            if attempt == retries:
                raise
            time.sleep(min(2 ** attempt, 30))
    return False


def read_hour(path: Path) -> tuple[dict[str, list[int]], int]:
    """원본 파일 → {page_key: [데스크톱, 모바일]}, 원본 줄 수"""
    pages: dict[str, list[int]] = {}
    rows = 0
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            rec = json.loads(line)
            rows += 1
            v = pages.setdefault(rec["page_key"], [0, 0])
            v[0 if rec["domain_code"] == "ko" else 1] += int(rec["views"])
    return pages, rows


# ---------------------------------------------------------------------------
# DB
# ---------------------------------------------------------------------------
def connect():
    """psycopg(3) 우선, 없으면 psycopg2. (드라이버 이름, 연결) 반환"""
    kw = dict(host=os.environ.get("PG_HOST", "localhost"), port=int(os.environ.get("PG_PORT", "5432")),
              dbname=os.environ.get("POSTGRES_DB", "wiki_radar"), user=os.environ.get("POSTGRES_USER", "wiki"),
              password=os.environ.get("POSTGRES_PASSWORD"), connect_timeout=10)
    try:
        import psycopg
        return "psycopg", psycopg.connect(**kw)
    except ImportError:
        import psycopg2
        return "psycopg2", psycopg2.connect(**kw)


def describe_target() -> str:
    return (f"{os.environ.get('PG_HOST', 'localhost')}:{os.environ.get('PG_PORT', '5432')}/"
            f"{os.environ.get('POSTGRES_DB', 'wiki_radar')} user={os.environ.get('POSTGRES_USER', 'wiki')}")


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL.read_text(encoding="utf-8"))
    conn.commit()


COPY_SQL = ("COPY pageviews_hourly (hour_start, wiki, page_key, views_desktop, views_mobile, views) "
            "FROM STDIN WITH (FORMAT csv)")


def copy_rows(driver: str, cur, buf: io.StringIO) -> None:
    if driver == "psycopg":
        with cur.copy(COPY_SQL) as c:
            c.write(buf.getvalue())
    else:
        buf.seek(0)
        cur.copy_expert(COPY_SQL, buf)


def load_hour(driver: str, conn, hour_start: datetime, pages: dict[str, list[int]], raw_rows: int,
              min_views: int = DEFAULT_MIN_VIEWS) -> HourResult:
    """그 시간 행 교체 (한 트랜잭션)"""
    hs = cp.iso_z(hour_start)
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")   # 제목의 쉼표·따옴표는 csv 규칙대로 처리
    r = HourResult(hs, cp.file_name(hour_start), raw_rows, len(pages), 0, 0, 0)
    for page_key, (desk, mob) in pages.items():
        total = desk + mob
        r.views_all += total
        if total < min_views:
            continue
        w.writerow([hs, WIKI, page_key, desk, mob, total])
        r.pages += 1
        r.views_sum += total
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM pageviews_hourly WHERE hour_start = %s AND wiki = %s", (hs, WIKI))
            copy_rows(driver, cur, buf)
            cur.execute(
                "INSERT INTO pageviews_load_log (hour_start, source_file, raw_rows, min_views, pages_all, "
                "views_all, pages, views_sum) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (hour_start) DO UPDATE SET source_file = EXCLUDED.source_file, "
                "raw_rows = EXCLUDED.raw_rows, min_views = EXCLUDED.min_views, pages_all = EXCLUDED.pages_all, "
                "views_all = EXCLUDED.views_all, pages = EXCLUDED.pages, views_sum = EXCLUDED.views_sum, "
                "loaded_at = now()",
                (hs, r.source_file, raw_rows, min_views, r.pages_all, r.views_all, r.pages, r.views_sum))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return r


CHECK_SQL = """
select to_char(h.hour_start at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') as hour_start,
       coalesce(p.rows, 0) as rows, coalesce(p.views, 0) as views,
       l.pages as logged_pages, l.views_sum as logged_views
from generate_series(%(lo)s::timestamptz, %(hi)s::timestamptz - interval '1 hour', interval '1 hour') as h(hour_start)
left join (select hour_start, count(*) as rows, sum(views) as views
           from pageviews_hourly where hour_start >= %(lo)s and hour_start < %(hi)s and wiki = %(wiki)s
           group by hour_start) p on p.hour_start = h.hour_start
left join pageviews_load_log l on l.hour_start = h.hour_start
order by 1
"""


def check_day(conn, day: date, expected: dict[str, HourResult] | None = None) -> tuple[list[dict], list[str]]:
    """DB 상태 점검: 24시간 모두 있음, 시간마다 행 > 0, 행 수·조회수 = 적재 기록 (= 원본 파일 값)"""
    lo = day_hours(day)[0]
    with conn.cursor() as cur:
        cur.execute(CHECK_SQL, {"lo": lo, "hi": lo + timedelta(days=1), "wiki": WIKI})
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    problems = []
    for r in rows:
        h = r["hour_start"]
        if r["logged_pages"] is None:
            problems.append(f"{h} 적재 기록 없음")
            continue
        if r["rows"] == 0:
            problems.append(f"{h} 행 0")
        if r["rows"] != r["logged_pages"] or r["views"] != r["logged_views"]:
            problems.append(f"{h} DB {r['rows']}행·{r['views']}회 ≠ 적재 기록 {r['logged_pages']}행·{r['logged_views']}회")
        if expected and h in expected:
            e = expected[h]
            if (r["rows"], r["views"]) != (e.pages, e.views_sum):
                problems.append(f"{h} DB {r['rows']}행·{r['views']}회 ≠ 원본 파일 {e.pages}행·{e.views_sum}회")
    if len(rows) != 24:
        problems.append(f"시간 수 {len(rows)} ≠ 24")
    return rows, problems


# ---------------------------------------------------------------------------
# 실행
# ---------------------------------------------------------------------------
def fetch_day(day: date, data_dir: Path, base_url: str, log_fn=log.info) -> int:
    """24시간 원본 확보. 새로 받은 파일 수 반환"""
    n = 0
    for h in day_hours(day):
        if ensure_file(data_dir, h, base_url):
            n += 1
    log_fn(f"{day.isoformat()} 원본 파일 24개 확보 (새로 받음 {n}개, 이미 있음 {24 - n}개)")
    return n


def load_day(day: date, data_dir: Path, min_views: int = DEFAULT_MIN_VIEWS, log_fn=log.info) -> list[HourResult]:
    driver, conn = connect()
    try:
        ensure_schema(conn)
        results = []
        for h in day_hours(day):
            path = raw_path(data_dir, h)
            if not path.exists():
                raise NotReady(f"원본 파일 없음: {path} (먼저 받아야 함)")
            pages, raw_rows = read_hour(path)
            results.append(load_hour(driver, conn, h, pages, raw_rows, min_views))
        t = totals(results)
        log_fn(f"{day.isoformat()} 적재 완료: 24시간, 원본 {t['raw_rows']:,}줄 → 문서 {t['pages_all']:,}개 중 "
               f"조회수 {min_views} 이상 {t['pages']:,}행 적재 (조회수 {t['views_sum']:,} / 전체 {t['views_all']:,})")
        return results
    finally:
        conn.close()


def totals(results: list[HourResult]) -> dict:
    return {k: sum(getattr(r, k) for r in results) for k in ("raw_rows", "pages_all", "views_all", "pages", "views_sum")}


def summarize(day: date, rows: list[dict]) -> dict:
    return {"date": day.isoformat(), "hours": len(rows),
            "rows": int(sum(r["rows"] for r in rows)), "views": int(sum(r["views"] for r in rows)),
            "min_rows_per_hour": int(min((r["rows"] for r in rows), default=0))}


def to_markdown(summary: dict, t: dict | None = None) -> str:
    out = ["| 항목 | 값 |", "|---|---|",
           f"| 날짜 (UTC) | {summary['date']} |",
           f"| 시간 수 | {summary['hours']} |"]
    if t is not None:
        out += [f"| 원본 줄 수 (ko + ko.m) | {t['raw_rows']:,} |",
                f"| 문서 × 1시간 (데스크톱·모바일 합침) | {t['pages_all']:,} |",
                f"| 전체 조회수 | {t['views_all']:,} |"]
    out += [f"| 적재 행 (기준 이상) | {summary['rows']:,} |",
            f"| 적재 조회수 | {summary['views']:,} |",
            f"| 시간당 최소 행 | {summary['min_rows_per_hour']:,} |"]
    return "\n".join(out)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="시간별 조회수 하루치 적재 (UTC 날짜)")
    p.add_argument("--date", required=True, type=date.fromisoformat, help="처리 날짜 (UTC). 예: 2026-12-15")
    p.add_argument("--data-dir", default="data", help="데이터 폴더 (수집기와 같음)")
    p.add_argument("--base-url", default=cp.DEFAULT_BASE_URL)
    p.add_argument("--no-fetch", action="store_true", help="받지 않고 이미 있는 파일만 적재")
    p.add_argument("--min-views", type=int, default=DEFAULT_MIN_VIEWS, help="이 값 이상인 문서만 적재 (기본 2)")
    p.add_argument("--env-file", default=".env")
    return p.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    a = parse_args(argv)
    import consume_edits
    consume_edits.load_env_file(Path(a.env_file))
    log.info("DB 접속 %s (비밀번호 제외)", describe_target())
    data_dir = Path(a.data_dir)
    try:
        if not a.no_fetch:
            fetch_day(a.date, data_dir, a.base_url)
        results = load_day(a.date, data_dir, a.min_views)
    except NotReady as e:
        log.error("%s", e)
        return 3
    _, conn = connect()
    try:
        rows, problems = check_day(conn, a.date, {r.hour_start: r for r in results})
    finally:
        conn.close()
    print(to_markdown(summarize(a.date, rows), totals(results)))
    for pr in problems:
        log.error("불일치: %s", pr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["day_hours", "raw_path", "ensure_file", "read_hour", "connect", "ensure_schema", "load_hour",
           "check_day", "fetch_day", "load_day", "totals", "summarize", "to_markdown", "NotReady", "HourResult",
           "asdict", "DEFAULT_MIN_VIEWS"]
