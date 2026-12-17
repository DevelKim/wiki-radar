"""
위키백과 편집 스트림(EventStreams recentchange) 수집기

- 전 세계 위키 편집 이벤트를 SSE로 받아 한국어 위키(kowiki)만 골라 저장함
- 저장 대상 (--sink)
    - file (기본): JSON Lines, UTC 기준 날짜/시간 파티션 → data/raw/edits/date=YYYY-MM-DD/hour=HH.jsonl
    - kafka: Kafka 토픽(기본 wiki.edits)으로 전송, key = "{wiki}:{page_key}"
    - both: 파일 저장 + Kafka 전송
- 품질 규칙을 어긴 이벤트는 data/rejected/ 에 사유와 함께 따로 저장함
- 마지막으로 저장(전송 확인)한 이벤트 ID를 체크포인트로 남김 → 다시 실행하면 이어서 받음
- file 모드는 표준 라이브러리만 사용 (Python 3.10 이상), kafka 모드는 confluent-kafka 필요

실행 예:
    python collector/collect_edits.py --duration 300
    python collector/collect_edits.py --duration 300 --sink both
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import http.client
import json
import logging
import os
import secrets
import signal
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
# 위키미디어 정책상 도구를 식별할 수 있는 User-Agent 필요
USER_AGENT = "wiki-radar-study/0.1 (personal data-pipeline study project)"
VALID_TYPES = {"edit", "new", "log", "categorize"}

log = logging.getLogger("collect_edits")


# ---------------------------------------------------------------------------
# 체크포인트 · 해시 키
# ---------------------------------------------------------------------------
class Checkpoint:
    """마지막으로 저장한 SSE 이벤트 ID를 파일에 보관"""

    def __init__(self, path: Path):
        self.path = path

    def load(self) -> str | None:
        if not self.path.exists():
            return None
        data = json.loads(self.path.read_text(encoding="utf-8"))
        return data.get("last_event_id")

    def save(self, last_event_id: str) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(
                {
                    "last_event_id": last_event_id,
                    "saved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        tmp.replace(self.path)  # 원자적 교체: 중간에 꺼져도 파일이 깨지지 않음


def load_hash_key(state_dir: Path) -> bytes:
    """편집자 이름을 해시할 비밀 키. 환경 변수 우선, 없으면 state 폴더에 생성해 재사용"""
    env_key = os.environ.get("WIKI_RADAR_HASH_KEY")
    if env_key:
        return env_key.encode("utf-8")
    key_file = state_dir / "hash_key"
    if not key_file.exists():
        state_dir.mkdir(parents=True, exist_ok=True)
        key_file.write_text(secrets.token_hex(32), encoding="utf-8")
        log.info("해시 키 새로 생성: %s (git에 올리지 말 것)", key_file)
    return key_file.read_text(encoding="utf-8").strip().encode("utf-8")


# ---------------------------------------------------------------------------
# 변환 · 검증
# ---------------------------------------------------------------------------
class ValidationError(Exception):
    pass


def parse_dt(value: str) -> datetime:
    # 예: 2026-12-08T04:44:25.290Z
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def transform(event: dict, hash_key: bytes, ingested_at: str) -> dict:
    """원본 이벤트 → 저장용 레코드. 품질 규칙을 어기면 ValidationError."""
    meta = event.get("meta") or {}
    event_id = meta.get("id")
    dt_raw = meta.get("dt")
    title = event.get("title")
    ev_type = event.get("type")
    namespace = event.get("namespace")

    # 품질 규칙 (필수 필드 · 형식 · 허용값)
    if not event_id:
        raise ValidationError("missing meta.id")
    if not dt_raw:
        raise ValidationError("missing meta.dt")
    try:
        dt = parse_dt(dt_raw)
    except ValueError:
        raise ValidationError(f"invalid meta.dt: {dt_raw!r}")
    if not isinstance(title, str) or not title.strip():
        raise ValidationError("missing title")
    if ev_type not in VALID_TYPES:
        raise ValidationError(f"unknown type: {ev_type!r}")
    if not isinstance(namespace, int):
        raise ValidationError(f"invalid namespace: {namespace!r}")
    if not isinstance(event.get("bot"), bool):
        raise ValidationError("missing bot flag")

    length = event.get("length") or {}
    revision = event.get("revision") or {}
    user = event.get("user")

    return {
        "event_id": event_id,
        "event_time": dt.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "wiki": event.get("wiki"),
        "change_type": ev_type,
        "namespace": namespace,
        "title": title,
        "page_key": title.replace(" ", "_"),  # 조회수 파일과 맞추기 위한 키
        "is_bot": event["bot"],
        "is_minor": event.get("minor"),
        # 편집자 이름(또는 IP)은 원문 대신 HMAC-SHA256 해시 앞 16자리만 저장
        "user_hash": (
            hmac.new(hash_key, user.encode("utf-8"), hashlib.sha256).hexdigest()[:16]
            if user
            else None
        ),
        "len_old": length.get("old"),
        "len_new": length.get("new"),
        "rev_old": revision.get("old"),
        "rev_new": revision.get("new"),
        "ingested_at": ingested_at,
    }


# ---------------------------------------------------------------------------
# 저장
# ---------------------------------------------------------------------------
class PartitionWriter:
    """UTC 날짜/시간 파티션 파일에 JSON Lines로 추가 기록"""

    def __init__(self, base: Path):
        self.base = base
        self._files: dict[Path, object] = {}

    def write(self, record: dict, dt: datetime) -> Path:
        return self.write_line(json.dumps(record, ensure_ascii=False), dt)

    def write_line(self, line: str, dt: datetime) -> Path:
        """문자열 한 줄을 가공 없이 그대로 기록 (원본 보관용)"""
        path = self.base / f"date={dt:%Y-%m-%d}" / f"hour={dt:%H}.jsonl"
        f = self._files.get(path)
        if f is None:
            path.parent.mkdir(parents=True, exist_ok=True)
            f = path.open("a", encoding="utf-8")
            self._files[path] = f
        f.write(line + "\n")
        return path

    def flush(self) -> None:
        for f in self._files.values():
            f.flush()
            os.fsync(f.fileno())

    def close(self) -> None:
        self.flush()
        for f in self._files.values():
            f.close()
        self._files.clear()


# ---------------------------------------------------------------------------
# SSE 읽기
# ---------------------------------------------------------------------------
def iter_sse(url: str, last_event_id: str | None, timeout: float):
    """SSE 응답을 (event_id, data) 단위로 돌려줌"""
    headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
    if last_event_id:
        headers["Last-Event-ID"] = last_event_id  # 이어 받기
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        ev_id, data_lines = None, []
        for raw in resp:
            line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            if line == "":  # 빈 줄 = 이벤트 하나 끝
                if data_lines:
                    yield ev_id, "\n".join(data_lines)
                ev_id, data_lines = None, []
            elif line.startswith(":"):  # 주석(keep-alive)
                continue
            else:
                field, _, value = line.partition(":")
                value = value[1:] if value.startswith(" ") else value
                if field == "id":
                    ev_id = value
                elif field == "data":
                    data_lines.append(value)


# ---------------------------------------------------------------------------
# 메인 루프
# ---------------------------------------------------------------------------
class Stats:
    def __init__(self):
        self.received = 0   # 스트림에서 받은 전체 이벤트
        self.skipped = 0    # 대상 위키가 아니라 건너뜀
        self.saved = 0      # 저장 성공
        self.failed = 0     # 파싱/검증/저장 실패
        self.reconnects = 0
        self.sent = None    # Kafka 전송 확인 건수 (kafka 모드에서만 값 있음)

    def line(self, elapsed: float) -> str:
        rate = self.saved / elapsed * 60 if elapsed > 0 else 0
        return (
            f"received={self.received} saved={self.saved} failed={self.failed} "
            f"skipped={self.skipped} reconnects={self.reconnects} "
            + (f"sent={self.sent} " if self.sent is not None else "")
            + f"elapsed={elapsed:.1f}s saved_per_min={rate:.1f}"
        )


def run(args) -> Stats:
    out_dir = Path(args.out_dir)
    state_dir = Path(args.state_dir)
    checkpoint = Checkpoint(state_dir / "edits_checkpoint.json")
    hash_key = load_hash_key(state_dir)
    sinks: list = []
    kafka = None
    if args.sink in ("file", "both"):
        sinks.append(PartitionWriter(out_dir / "raw" / "edits"))
    if args.sink in ("kafka", "both"):
        from kafka_sink import KafkaSink, KafkaDeliveryError  # noqa: F401 (kafka 모드에서만 필요)
        kafka = KafkaSink(args.bootstrap, args.topic)
        sinks.append(kafka)
    rejected = PartitionWriter(out_dir / "rejected" / "edits")
    # --keep-raw: 변환 전 원본(SSE data 문자열)을 그대로 보관. 편집자 이름 등 개인정보 포함
    landing = PartitionWriter(out_dir / "landing" / "edits") if args.keep_raw else None
    stats = Stats()

    stop = {"flag": False}

    def _stop(signum, _frame):
        log.info("종료 신호(%s) 받음 → 저장 후 종료", signal.Signals(signum).name)
        stop["flag"] = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    last_id = None if args.no_resume else checkpoint.load()
    pending_id = last_id
    log.info(
        "수집 시작 url=%s wiki=%s duration=%s max_events=%s resume_from=%s sink=%s%s",
        args.url, args.wiki, args.duration, args.max_events,
        "있음" if last_id else "없음(현재 시점부터)", args.sink,
        f" topic={args.topic} bootstrap={args.bootstrap}" if kafka else "",
    )

    started = time.monotonic()
    last_flush = last_report = started
    backoff = 1.0

    def time_up() -> bool:
        if stop["flag"]:
            return True
        if args.duration and time.monotonic() - started >= args.duration:
            return True
        if args.max_events and stats.saved >= args.max_events:
            return True
        return False

    def commit():
        # 데이터 저장(파일 디스크 반영·Kafka 전송 확인)이 끝난 뒤에 체크포인트 저장
        # → 체크포인트가 데이터보다 앞서지 않음. Kafka 전송 실패 시 예외 → 체크포인트 저장 안 함
        for s in sinks:
            s.flush()
        rejected.flush()
        if landing:
            landing.flush()
        if kafka:
            stats.sent = kafka.delivered
        if pending_id:
            checkpoint.save(pending_id)

    try:
        while not time_up():
            try:
                for ev_id, data in iter_sse(args.url, pending_id, args.timeout):
                    backoff = 1.0
                    stats.received += 1
                    # event_time과 같은 형식(UTC, 밀리초, Z). 초 단위로 자르면 수집 지연이 최대 1초 작게 계산됨
                    ingested_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                    try:
                        event = json.loads(data)
                    except json.JSONDecodeError as e:
                        stats.failed += 1
                        rejected.write(
                            {"reason": f"json decode error: {e}", "raw": data[:2000],
                             "ingested_at": ingested_at},
                            datetime.now(timezone.utc),
                        )
                    else:
                        if event.get("wiki") != args.wiki:
                            stats.skipped += 1
                        else:
                            if landing:
                                # 변환 전 원본 문자열을 받은 그대로 기록 (받은 시각 기준 파티션)
                                landing.write_line(data, datetime.now(timezone.utc))
                            try:
                                rec = transform(event, hash_key, ingested_at)
                                dt = parse_dt(rec["event_time"])
                                for s in sinks:
                                    s.write(rec, dt)
                                stats.saved += 1
                            except ValidationError as e:
                                stats.failed += 1
                                rejected.write(
                                    {"reason": str(e), "raw": event, "ingested_at": ingested_at},
                                    datetime.now(timezone.utc),
                                )
                            except OSError as e:
                                stats.failed += 1
                                log.error("저장 실패: %s", e)
                    if ev_id:
                        pending_id = ev_id

                    now = time.monotonic()
                    if now - last_flush >= args.flush_sec:
                        commit()
                        last_flush = now
                    if now - last_report >= args.report_sec:
                        log.info("진행 %s", stats.line(now - started))
                        last_report = now
                    if time_up():
                        break
                else:
                    # 서버가 스트림을 정상 종료한 경우 → 재연결
                    if not time_up():
                        stats.reconnects += 1
                        log.warning("스트림 종료됨 → 재연결")
            # http.client.HTTPException: 서버가 응답 도중 연결을 끊을 때 나는 IncompleteRead 등.
            # OSError 계열이 아니라서 따로 잡아야 함 (2026-12-14 실행 중 발생)
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError,
                    http.client.HTTPException) as e:
                if time_up():
                    break
                stats.reconnects += 1
                commit()
                log.warning("연결 오류: %s → %.0f초 후 재연결", e, backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)
    finally:
        try:
            commit()
        except Exception as e:  # Kafka 전송 실패 등 → 체크포인트 저장 안 하고 종료
            log.error("마지막 저장 실패 (체크포인트 갱신 안 함): %s", e)
        for s in sinks:
            if s is not kafka:
                s.close()
        rejected.close()
        if landing:
            landing.close()
        elapsed = time.monotonic() - started
        log.info("수집 종료 %s", stats.line(elapsed))
    return stats


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="위키백과 편집 스트림 수집기")
    p.add_argument("--url", default=DEFAULT_URL, help="SSE 스트림 주소")
    p.add_argument("--wiki", default="kowiki", help="저장할 위키 (기본 kowiki)")
    p.add_argument("--out-dir", default="data", help="데이터 저장 폴더")
    p.add_argument("--state-dir", default=".state", help="체크포인트·해시 키 폴더")
    p.add_argument("--log-file", default="logs/collect_edits.log", help="로그 파일")
    p.add_argument("--duration", type=float, default=0, help="실행 시간(초). 0이면 계속 실행")
    p.add_argument("--max-events", type=int, default=0, help="저장 건수 상한. 0이면 제한 없음")
    p.add_argument("--flush-sec", type=float, default=5, help="디스크 반영·체크포인트 주기(초)")
    p.add_argument("--report-sec", type=float, default=60, help="진행 로그 주기(초)")
    p.add_argument("--timeout", type=float, default=30, help="네트워크 읽기 타임아웃(초)")
    p.add_argument("--no-resume", action="store_true", help="체크포인트를 무시하고 현재 시점부터")
    p.add_argument("--keep-raw", action="store_true",
                   help="변환 전 원본을 data/landing/ 에 그대로 보관 (개인정보 포함, git 제외)")
    p.add_argument("--sink", choices=["file", "kafka", "both"], default="file",
                   help="저장 대상: file(기본) · kafka · both")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
                   help="Kafka 주소 (기본: 환경 변수 KAFKA_BOOTSTRAP 또는 localhost:9092)")
    p.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "wiki.edits"), help="Kafka 토픽")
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
