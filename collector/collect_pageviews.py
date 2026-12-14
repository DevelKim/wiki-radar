"""
위키백과 시간별 조회수 파일(pageviews) 수집기

- dumps.wikimedia.org 의 1시간 단위 gzip 파일을 받아 한국어 위키백과(ko, ko.m) 줄만 저장함
- 파일 이름 시각 = 집계 구간의 끝 시각(UTC)
    - 저장은 구간 시작 시각(hour_start) 기준 파티션으로 함 → 편집 데이터의 hour 파티션과 같은 구간
    - 예: pageviews-20261214-030000.gz → 02:00~03:00 UTC → data/raw/pageviews/date=2026-12-14/hour=02.jsonl.gz
- 이미 저장한 시간은 건너뜀 → 여러 번 실행해도 결과 같음
- 체크포인트 다음 시간부터 순서대로 받음. 아직 공개 안 된 파일(404)을 만나면 그 회차는 멈춤
- --every 를 주면 일정 간격으로 반복 실행함
- 표준 라이브러리만 사용 (Python 3.10 이상)

실행 예:
    python collector/collect_pageviews.py                  # 밀린 시간 받고 종료
    python collector/collect_pageviews.py --every 30       # 30분마다 반복
    python collector/collect_pageviews.py --start 2026-12-14T00 --end 2026-12-14T03
"""

from __future__ import annotations

import argparse
import gzip
import http.client
import json
import logging
import os
import signal
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

DEFAULT_BASE_URL = "https://dumps.wikimedia.org/other/pageviews"
# 위키미디어 정책상 도구를 식별할 수 있는 User-Agent 필요
USER_AGENT = "wiki-radar-study/0.1 (personal data-pipeline study project)"
# 저장 대상 도메인 코드 → 접속 경로
TARGET_DOMAINS = {"ko": "desktop", "ko.m": "mobile-web"}
TARGET_PREFIXES = tuple(f"{d} ".encode() for d in TARGET_DOMAINS)
HOUR = timedelta(hours=1)

log = logging.getLogger("collect_pageviews")


# ---------------------------------------------------------------------------
# 시각 · 경로
# ---------------------------------------------------------------------------
def floor_hour(dt: datetime) -> datetime:
    return dt.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


def parse_hour(value: str) -> datetime:
    """'2026-12-14T02' 또는 '2026-12-14T02:00:00Z' → UTC 정시"""
    v = value.replace("Z", "+00:00")
    if len(v) == 13:  # YYYY-MM-DDTHH
        v += ":00:00+00:00"
    dt = datetime.fromisoformat(v)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return floor_hour(dt)


def iso_z(dt: datetime, ms: bool = False) -> str:
    return dt.isoformat(timespec="milliseconds" if ms else "seconds").replace("+00:00", "Z")


def file_name(hour_start: datetime) -> str:
    # 파일 이름은 구간 끝 시각 → 시작 시각 + 1시간
    end = hour_start + HOUR
    return f"pageviews-{end:%Y%m%d-%H}0000.gz"


def file_url(base_url: str, hour_start: datetime) -> str:
    end = hour_start + HOUR
    return f"{base_url}/{end:%Y}/{end:%Y-%m}/{file_name(hour_start)}"


def partition(base: Path, hour_start: datetime, suffix: str) -> Path:
    return base / f"date={hour_start:%Y-%m-%d}" / f"hour={hour_start:%H}{suffix}"


# ---------------------------------------------------------------------------
# 체크포인트
# ---------------------------------------------------------------------------
class Checkpoint:
    """마지막으로 저장 완료한 hour_start 보관"""

    def __init__(self, path: Path):
        self.path = path

    def load(self) -> datetime | None:
        if not self.path.exists():
            return None
        return parse_hour(json.loads(self.path.read_text(encoding="utf-8"))["last_hour_start"])

    def save(self, hour_start: datetime) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({
            "last_hour_start": iso_z(hour_start),
            "saved_at": iso_z(datetime.now(timezone.utc)),
        }), encoding="utf-8")
        tmp.replace(self.path)  # 원자적 교체


# ---------------------------------------------------------------------------
# 한 줄 변환 · 검증
# ---------------------------------------------------------------------------
class LineError(Exception):
    pass


def parse_line(line: bytes, hour_start: str, source: str, ingested_at: str) -> dict:
    """'ko.m 문서_제목 12 0' → 저장용 레코드. 규칙 위반 시 LineError"""
    try:
        text = line.decode("utf-8").rstrip("\r\n")
    except UnicodeDecodeError:
        raise LineError("invalid utf-8")
    parts = text.split(" ")
    if len(parts) != 4:
        raise LineError(f"field count {len(parts)} != 4")
    domain, page_key, views_raw, _size = parts  # 4번째(응답 크기)는 항상 0이라 버림
    if not page_key:
        raise LineError("empty title")
    try:
        views = int(views_raw)
    except ValueError:
        raise LineError(f"invalid views: {views_raw!r}")
    if views < 1:
        raise LineError(f"views < 1: {views}")
    return {
        "hour_start": hour_start,
        "domain_code": domain,
        "access": TARGET_DOMAINS[domain],
        "page_key": page_key,                     # 편집 데이터 page_key 와 같은 형식 (공백 = _)
        "title": page_key.replace("_", " "),
        "views": views,
        "source_file": source,
        "ingested_at": ingested_at,
    }


# ---------------------------------------------------------------------------
# 파일 1개 처리
# ---------------------------------------------------------------------------
class NotPublished(Exception):
    """아직 공개 안 된 파일 (HTTP 404)"""


class FileStats:
    def __init__(self):
        self.lines = 0      # 파일 전체 줄 수 (전 세계 위키)
        self.saved = 0      # 저장한 ko·ko.m 줄 수
        self.rejected = 0   # 규칙 위반 줄 수
        self.views = 0      # 저장한 조회수 합계
        self.bytes = 0      # 내려받은 gzip 크기


class CountingReader:
    """내려받은 바이트 수를 세는 래퍼"""

    def __init__(self, raw):
        self.raw, self.count = raw, 0

    def read(self, n=-1):
        b = self.raw.read(n)
        self.count += len(b)
        return b


def fetch_hour(url: str, hour_start: datetime, out_dir: Path, timeout: float) -> FileStats:
    """
    파일 1개를 내려받으며 바로 압축 해제·필터링해 저장
    - 임시 파일에 쓰고 끝까지 성공했을 때만 이름을 바꿈 → 중간 실패 시 반쪽 파일 안 남음
    """
    st = FileStats()
    hs = iso_z(hour_start)
    src = file_name(hour_start)
    ingested_at = iso_z(datetime.now(timezone.utc), ms=True)
    out = partition(out_dir / "raw" / "pageviews", hour_start, ".jsonl.gz")
    rej = partition(out_dir / "rejected" / "pageviews", hour_start, ".jsonl")
    out.parent.mkdir(parents=True, exist_ok=True)
    rej.parent.mkdir(parents=True, exist_ok=True)
    out_tmp, rej_tmp = out.with_name(out.name + ".part"), rej.with_name(rej.name + ".part")

    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            raise NotPublished(url) from e
        raise

    try:
        with resp, gzip.GzipFile(fileobj=CountingReader(resp)) as gz, \
                gzip.open(out_tmp, "wt", encoding="utf-8") as fo, \
                rej_tmp.open("w", encoding="utf-8") as fr:
            reader = gz.fileobj
            for line in gz:
                st.lines += 1
                if not line.startswith(TARGET_PREFIXES):
                    continue
                try:
                    rec = parse_line(line, hs, src, ingested_at)
                except LineError as e:
                    st.rejected += 1
                    fr.write(json.dumps({
                        "reason": str(e), "raw": line.decode("utf-8", "replace").rstrip("\n")[:500],
                        "source_file": src, "ingested_at": ingested_at,
                    }, ensure_ascii=False) + "\n")
                    continue
                fo.write(json.dumps(rec, ensure_ascii=False) + "\n")
                st.saved += 1
                st.views += rec["views"]
            st.bytes = reader.count
    except BaseException:
        out_tmp.unlink(missing_ok=True)
        rej_tmp.unlink(missing_ok=True)
        raise

    out_tmp.replace(out)
    if st.rejected:
        rej_tmp.replace(rej)
    else:
        rej_tmp.unlink(missing_ok=True)
    return st


# ---------------------------------------------------------------------------
# 실행
# ---------------------------------------------------------------------------
class RunStats:
    def __init__(self):
        self.files_ok = 0
        self.files_skipped = 0     # 이미 저장돼 있어 건너뜀
        self.files_failed = 0
        self.not_published = 0
        self.saved = 0
        self.rejected = 0

    def line(self, elapsed: float) -> str:
        return (f"files_ok={self.files_ok} files_skipped={self.files_skipped} "
                f"files_failed={self.files_failed} not_published={self.not_published} "
                f"saved={self.saved} rejected={self.rejected} elapsed={elapsed:.1f}s")


def plan_hours(args, last_done: datetime | None, now: datetime) -> list[datetime]:
    """이번 회차에 받을 hour_start 목록"""
    end = parse_hour(args.end) if args.end else floor_hour(now)  # 진행 중인 시간은 제외
    if args.start:
        start = parse_hour(args.start)
    elif last_done:
        start = last_done + HOUR
    else:
        # 처음 실행: 최근 N시간부터 시도 (공개 지연 약 2~3시간이라 일부는 404)
        start = floor_hour(now) - args.backfill_hours * HOUR
    hours = []
    h = start
    while h < end and len(hours) < args.max_files:
        hours.append(h)
        h += HOUR
    return hours


def run_once(args, checkpoint: Checkpoint, stop: dict) -> RunStats:
    rs = RunStats()
    out_dir = Path(args.out_dir)
    last_done = None if args.start else checkpoint.load()
    hours = plan_hours(args, last_done, datetime.now(timezone.utc))
    if not hours:
        log.info("받을 시간 없음 (마지막 저장 %s)", iso_z(last_done) if last_done else "-")
        return rs
    log.info("회차 시작 대상 %s ~ %s (%d개)", iso_z(hours[0]), iso_z(hours[-1]), len(hours))

    for h in hours:
        if stop["flag"]:
            break
        out = partition(out_dir / "raw" / "pageviews", h, ".jsonl.gz")
        if out.exists() and not args.force:
            rs.files_skipped += 1
            if not args.start:
                checkpoint.save(h)
            continue
        url = file_url(args.base_url, h)
        for attempt in range(1, args.retries + 1):
            t0 = time.monotonic()
            try:
                st = fetch_hour(url, h, out_dir, args.timeout)
            except NotPublished:
                rs.not_published += 1
                log.info("아직 공개 안 됨 %s → 이번 회차 종료", file_name(h))
                return rs
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError,
                    http.client.HTTPException, EOFError, gzip.BadGzipFile) as e:
                log.warning("파일 실패 %s (%d/%d): %s", file_name(h), attempt, args.retries, e)
                if attempt == args.retries or stop["flag"]:
                    rs.files_failed += 1
                    # 순서를 지키기 위해 실패한 시간 뒤로는 진행 안 함 → 다음 회차에 재시도
                    log.error("재시도 초과 %s → 이번 회차 종료", file_name(h))
                    return rs
                time.sleep(min(2 ** attempt, 30))
                continue
            rs.files_ok += 1
            rs.saved += st.saved
            rs.rejected += st.rejected
            if not args.start:
                checkpoint.save(h)
            log.info(
                "파일 완료 hour_start=%s file=%s lines=%d saved=%d rejected=%d views=%d "
                "size=%.1fMB elapsed=%.1fs",
                iso_z(h), file_name(h), st.lines, st.saved, st.rejected, st.views,
                st.bytes / 1024 / 1024, time.monotonic() - t0,
            )
            break
    return rs


def run(args) -> RunStats:
    checkpoint = Checkpoint(Path(args.state_dir) / "pageviews_checkpoint.json")
    stop = {"flag": False}

    def _stop(signum, _frame):
        log.info("종료 신호(%s) 받음 → 현재 파일 처리 후 종료", signal.Signals(signum).name)
        stop["flag"] = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    total = RunStats()
    started = time.monotonic()
    log.info("수집 시작 base_url=%s every=%s분 resume_from=%s", args.base_url, args.every or "-",
             "start 지정" if args.start else ("있음" if checkpoint.load() else "없음"))
    try:
        while True:
            rs = run_once(args, checkpoint, stop)
            for k in vars(total):
                setattr(total, k, getattr(total, k) + getattr(rs, k))
            if not args.every or stop["flag"]:
                break
            log.info("다음 회차까지 %d분 대기", args.every)
            wake = time.monotonic() + args.every * 60
            while time.monotonic() < wake and not stop["flag"]:
                time.sleep(1)
            if stop["flag"]:
                break
    finally:
        log.info("수집 종료 %s", total.line(time.monotonic() - started))
    return total


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="위키백과 시간별 조회수 파일 수집기")
    p.add_argument("--base-url", default=DEFAULT_BASE_URL, help="조회수 파일 기본 주소")
    p.add_argument("--out-dir", default="data", help="데이터 저장 폴더")
    p.add_argument("--state-dir", default=".state", help="체크포인트 폴더")
    p.add_argument("--log-file", default="logs/collect_pageviews.log", help="로그 파일")
    p.add_argument("--start", help="받을 첫 hour_start (UTC), 예: 2026-12-14T00. 주면 체크포인트 무시·갱신 안 함")
    p.add_argument("--end", help="받을 마지막 hour_start 다음 시각 (UTC, 미포함)")
    p.add_argument("--backfill-hours", type=int, default=6, help="처음 실행 시 몇 시간 전부터 시도할지")
    p.add_argument("--max-files", type=int, default=24, help="한 회차에 받을 최대 파일 수")
    p.add_argument("--every", type=int, default=0, help="반복 간격(분). 0이면 한 번만 실행")
    p.add_argument("--retries", type=int, default=3, help="파일당 재시도 횟수")
    p.add_argument("--timeout", type=float, default=60, help="네트워크 읽기 타임아웃(초)")
    p.add_argument("--force", action="store_true", help="이미 저장된 시간도 다시 받음")
    return p.parse_args(argv)


def setup_logging(log_file: str) -> None:
    Path(log_file).parent.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%Y-%m-%d %H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_file, encoding="utf-8")):
        h.setFormatter(fmt)
        root.addHandler(h)


if __name__ == "__main__":
    a = parse_args()
    setup_logging(a.log_file)
    run(a)
