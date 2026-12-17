"""
편집 이벤트 재전송 도구: 저장해 둔 원본(JSONL) → Kafka

- 수집기가 --sink both 로 남긴 파일(data/raw/edits/date=*/hour=*.jsonl)에서 지정한 구간을 골라 같은 토픽으로 다시 보냄
    - 파일 한 줄 = 처음 Kafka 로 보낸 메시지 값과 같은 JSON → event_id·key 가 처음 보낸 것과 같음
    - 같은 데이터를 일부러 다시 보내는 상황(장애 복구 재처리, 체크포인트 되돌리기)을 재현하는 용도
- 구간 기준 (--by)
    - ingested_at (기본): 수집기가 받은 시각 → "특정 실행에서 보낸 것"을 고르기 쉬움
    - event_time: 원본 이벤트 시각
- 시각은 UTC(...Z) 또는 시간대 포함 형식(+09:00)으로 받음. 시간대가 없으면 UTC 로 처리
- 형식이 깨진 줄은 보내지 않고 건수만 셈
- Kafka 전송은 수집기와 같은 KafkaSink 사용 (멱등 Producer, key = {wiki}:{page_key})

실행 예:
    # 보낼 건수만 확인 (전송 안 함)
    python tools/replay_edits.py --from 2026-12-16T17:07:00+09:00 --to 2026-12-16T17:14:00+09:00 --dry-run
    # 실제 재전송
    python tools/replay_edits.py --from 2026-12-16T17:07:00+09:00 --to 2026-12-16T17:14:00+09:00
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector"))

log = logging.getLogger("replay_edits")

REQUIRED = ("event_id", "wiki", "page_key", "event_time", "ingested_at")


def parse_time(s: str) -> datetime:
    """ISO 시각 → aware datetime. Z 허용, 시간대 없으면 UTC"""
    dt = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def iter_files(in_dir: Path) -> list[Path]:
    """date=*/hour=* 파일을 경로 순(= 시간 순)으로 정렬"""
    files = [p for p in in_dir.rglob("*") if p.is_file() and (p.name.endswith(".jsonl") or p.name.endswith(".jsonl.gz"))]
    return sorted(files)


def iter_lines(path: Path) -> Iterator[str]:
    opener = gzip.open if path.name.endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield line


class Counts:
    def __init__(self):
        self.files = 0
        self.lines = 0      # 읽은 줄
        self.matched = 0    # 구간에 들어온 줄
        self.bad = 0        # 형식 오류로 건너뜀
        self.sent = 0       # 브로커 저장 확인 건수

    def line(self) -> str:
        return (f"files={self.files} lines={self.lines} matched={self.matched} "
                f"bad={self.bad} sent={self.sent}")


def select_records(in_dir: Path, start: datetime, end: datetime, by: str,
                   counts: Counts, limit: int = 0) -> Iterator[dict]:
    """구간 [start, end) 에 들어오는 레코드를 파일 순서대로 돌려줌"""
    for path in iter_files(in_dir):
        counts.files += 1
        for line in iter_lines(path):
            counts.lines += 1
            try:
                rec = json.loads(line)
                if not isinstance(rec, dict) or any(rec.get(k) in (None, "") for k in REQUIRED):
                    raise ValueError("missing fields")
                t = parse_time(rec[by])
            except (ValueError, TypeError):
                counts.bad += 1
                continue
            if start <= t < end:
                counts.matched += 1
                yield rec
                if limit and counts.matched >= limit:
                    return


def run(args, sink=None) -> Counts:
    start, end = parse_time(args.start), parse_time(args.end)
    if start >= end:
        raise SystemExit("--from 이 --to 보다 앞이어야 함")
    in_dir = Path(args.in_dir)
    if not in_dir.is_dir():
        raise SystemExit(f"입력 폴더 없음: {in_dir}")

    counts = Counts()
    log.info("재전송 시작 in_dir=%s by=%s from=%s to=%s dry_run=%s topic=%s bootstrap=%s",
             in_dir, args.by, start.astimezone(timezone.utc).isoformat(),
             end.astimezone(timezone.utc).isoformat(), args.dry_run, args.topic, args.bootstrap)
    t0 = time.monotonic()

    if args.dry_run:
        for _ in select_records(in_dir, start, end, args.by, counts, args.max_events):
            pass
        log.info("확인만 함 (전송 안 함) %s", counts.line())
        return counts

    if sink is None:
        from kafka_sink import KafkaSink
        sink = KafkaSink(args.bootstrap, args.topic, client_id="wiki-radar-replay")
    try:
        for rec in select_records(in_dir, start, end, args.by, counts, args.max_events):
            sink.write(rec)
            if counts.matched % 1000 == 0:
                log.info("진행 %s", counts.line())
        sink.flush()          # 전송 확인 실패 시 KafkaDeliveryError
    finally:
        counts.sent = sink.delivered
        log.info("재전송 종료 %s elapsed=%.1fs", counts.line(), time.monotonic() - t0)
    return counts


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="저장해 둔 편집 이벤트를 Kafka 로 다시 보냄")
    p.add_argument("--from", dest="start", required=True, help="시작 시각 (포함). 예: 2026-12-16T17:07:00+09:00")
    p.add_argument("--to", dest="end", required=True, help="끝 시각 (제외). 예: 2026-12-16T17:14:00+09:00")
    p.add_argument("--by", choices=["ingested_at", "event_time"], default="ingested_at", help="구간 기준 필드")
    p.add_argument("--in-dir", default="data/raw/edits", help="원본 폴더 (수집기 --out-dir 아래 raw/edits)")
    p.add_argument("--max-events", type=int, default=0, help="보낼 건수 상한. 0이면 제한 없음")
    p.add_argument("--dry-run", action="store_true", help="보낼 건수만 세고 전송하지 않음")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"), help="Kafka 주소")
    p.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "wiki.edits"), help="Kafka 토픽")
    p.add_argument("--log-file", default="logs/replay_edits.log", help="로그 파일")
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
