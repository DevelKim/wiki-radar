"""
편집 이벤트 Consumer: Kafka 토픽(wiki.edits) → PostgreSQL

- 저장 테이블 (스키마: db/init/001_schema.sql)
    - edits_received: 받은 메시지를 모두 기록. 같은 Kafka 메시지(topic·partition·offset)를 다시 읽은 경우만 거름
    - edits: event_id 기준 1건만 기록 (INSERT ... ON CONFLICT (event_id) DO NOTHING) → 중복 제거본
    - edits_rejected: 형식이 깨진 메시지
- 처리 순서: 메시지 묶음 읽기 → DB 트랜잭션 커밋 → Kafka offset 커밋
    - DB 커밋 전에 꺼지면 offset 도 커밋 안 됨 → 다시 켜면 그 메시지부터 다시 읽음 (누락 없음, at-least-once)
    - 다시 읽은 메시지는 위 두 규칙으로 걸러짐
- 접속 정보는 .env 또는 환경 변수에서 읽음 (코드에 비밀번호 없음)
- confluent-kafka, psycopg 필요 (requirements.txt)

실행 예:
    python consumer/consume_edits.py                    # 계속 실행 (Ctrl+C 로 종료)
    python consumer/consume_edits.py --idle-exit 30     # 30초 동안 새 메시지 없으면 종료
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime
from pathlib import Path

log = logging.getLogger("consume_edits")

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_SQL = ROOT / "db" / "init" / "001_schema.sql"

REQUIRED = ["event_id", "event_time", "wiki", "change_type", "namespace", "title",
            "page_key", "is_bot", "ingested_at"]
COLUMNS = ["event_id", "event_time", "wiki", "change_type", "namespace", "title", "page_key",
           "is_bot", "is_minor", "user_hash", "len_old", "len_new", "rev_old", "rev_new", "ingested_at"]

SQL_RECEIVED = (
    f"INSERT INTO edits_received ({', '.join(COLUMNS)}, kafka_topic, kafka_partition, kafka_offset) "
    f"VALUES ({', '.join(['%s'] * (len(COLUMNS) + 3))}) "
    "ON CONFLICT ON CONSTRAINT edits_received_kafka_pos DO NOTHING"
)
SQL_EDITS = (
    f"INSERT INTO edits ({', '.join(COLUMNS)}) VALUES ({', '.join(['%s'] * len(COLUMNS))}) "
    "ON CONFLICT (event_id) DO NOTHING"
)
SQL_REJECTED = (
    "INSERT INTO edits_rejected (reason, raw_value, kafka_topic, kafka_partition, kafka_offset) "
    "VALUES (%s, %s, %s, %s, %s) ON CONFLICT ON CONSTRAINT edits_rejected_kafka_pos DO NOTHING"
)


# ---------------------------------------------------------------------------
# 설정
# ---------------------------------------------------------------------------
def load_env_file(path: Path) -> None:
    """KEY=VALUE 형식 .env 읽기. 이미 설정된 환경 변수는 덮어쓰지 않음"""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def pg_target() -> dict:
    """접속 대상 (비밀번호 제외). 로그·오류 안내용"""
    return {
        "host": os.environ.get("PG_HOST", "localhost"),
        "port": int(os.environ.get("PG_PORT", "5432")),
        "dbname": os.environ.get("POSTGRES_DB", "wiki_radar"),
        "user": os.environ.get("POSTGRES_USER", "wiki"),
    }


def describe_target(t: dict) -> str:
    return f"{t['host']}:{t['port']}/{t['dbname']} user={t['user']}"


def pg_connect(schema: str):
    import psycopg
    conn = psycopg.connect(
        **pg_target(),
        password=os.environ.get("POSTGRES_PASSWORD"),
        options=f"-c search_path={schema}",
        connect_timeout=10,
    )
    return conn


def connect_or_exit(schema: str):
    """DB 접속. 실패 시 원인별 확인 사항을 로그로 남기고 종료 (코드 2)"""
    import psycopg
    target = describe_target(pg_target())
    log.info("DB 접속 %s schema=%s", target, schema)
    try:
        return pg_connect(schema)
    except psycopg.OperationalError as e:
        msg = str(e)
        log.error("DB 접속 실패 %s", target)
        log.error("원본 오류: %s", msg.strip().splitlines()[0] if msg.strip() else msg)
        if "password" in msg or "비밀번호" in msg:
            log.error("확인: 사용자가 그 서버에 있는지, .env 의 POSTGRES_PASSWORD 가 DB 비밀번호와 같은지")
        elif "does not exist" in msg or "존재하지" in msg:
            log.error("확인: POSTGRES_DB 데이터베이스가 그 서버에 만들어져 있는지")
        else:
            log.error("확인: 그 포트에서 PostgreSQL 이 실행 중인지 (netstat -ano | grep LISTEN | grep :%s)",
                      pg_target()["port"])
        log.error("참고: PC 에 PostgreSQL 이 따로 설치돼 있으면 5432 포트를 그 설치본이 사용함")
        if not os.environ.get("POSTGRES_PASSWORD"):
            log.error("참고: POSTGRES_PASSWORD 가 비어 있음 → .env 파일 위치(--env-file)와 내용 확인")
        sys.exit(2)


# ---------------------------------------------------------------------------
# 메시지 → 행
# ---------------------------------------------------------------------------
class BadMessage(Exception):
    pass


def parse_value(value: bytes | None) -> dict:
    """Kafka 메시지 값(JSON) → 레코드. 필수 필드·시각 형식 검사"""
    if value is None:
        raise BadMessage("empty value")
    try:
        rec = json.loads(value)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise BadMessage(f"json decode error: {e}")
    if not isinstance(rec, dict):
        raise BadMessage("value is not an object")
    missing = [k for k in REQUIRED if rec.get(k) in (None, "")]
    if missing:
        raise BadMessage(f"missing fields: {','.join(missing)}")
    for k in ("event_time", "ingested_at"):
        try:
            datetime.fromisoformat(str(rec[k]).replace("Z", "+00:00"))
        except ValueError:
            raise BadMessage(f"invalid {k}: {rec[k]!r}")
    return rec


class Stats:
    def __init__(self):
        self.consumed = 0      # Kafka 에서 읽은 메시지
        self.stored = 0        # edits_received 에 새로 저장
        self.dup_offset = 0    # 같은 Kafka 메시지를 다시 읽어 건너뜀
        self.unique_new = 0    # edits 에 새로 저장 (처음 보는 event_id)
        self.dup_event = 0     # 이미 있는 event_id (다시 보낸 데이터)
        self.rejected = 0      # 형식 오류
        self.batches = 0

    def line(self, elapsed: float) -> str:
        return (f"consumed={self.consumed} stored={self.stored} dup_offset={self.dup_offset} "
                f"unique_new={self.unique_new} dup_event={self.dup_event} rejected={self.rejected} "
                f"batches={self.batches} elapsed={elapsed:.1f}s")


def save_batch(conn, msgs, stats: Stats) -> None:
    """메시지 묶음을 한 트랜잭션으로 저장"""
    with conn.transaction():
        with conn.cursor() as cur:
            for m in msgs:
                pos = (m.topic(), m.partition(), m.offset())
                try:
                    rec = parse_value(m.value())
                except BadMessage as e:
                    raw = m.value().decode("utf-8", "replace")[:2000] if m.value() else None
                    cur.execute(SQL_REJECTED, (str(e), raw, *pos))
                    stats.rejected += 1
                    continue
                row = [rec.get(c) for c in COLUMNS]
                cur.execute(SQL_RECEIVED, (*row, *pos))
                if cur.rowcount == 1:
                    stats.stored += 1
                else:
                    stats.dup_offset += 1
                cur.execute(SQL_EDITS, row)
                if cur.rowcount == 1:
                    stats.unique_new += 1
                else:
                    stats.dup_event += 1


# ---------------------------------------------------------------------------
# 실행
# ---------------------------------------------------------------------------
def run(args) -> Stats:
    from confluent_kafka import Consumer, KafkaError

    conn = connect_or_exit(args.pg_schema)
    if args.init_schema:
        with conn.transaction():
            conn.execute(SCHEMA_SQL.read_text(encoding="utf-8"))
        log.info("스키마 생성·확인 완료 (%s, schema=%s)", SCHEMA_SQL.name, args.pg_schema)

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "enable.auto.commit": False,         # DB 커밋 후 직접 offset 커밋
        "auto.offset.reset": "earliest",     # 처음 보는 group 이면 토픽 처음부터
        "client.id": "wiki-radar-consumer",
    })

    def on_assign(_c, parts):
        log.info("파티션 할당 %s", ", ".join(f"{p.topic}[{p.partition}]" for p in parts))

    consumer.subscribe([args.topic], on_assign=on_assign)

    stop = {"flag": False}

    def _stop(signum, _frame):
        log.info("종료 신호(%s) 받음 → 현재 묶음 저장 후 종료", signal.Signals(signum).name)
        stop["flag"] = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    stats = Stats()
    started = last_msg = last_report = time.monotonic()
    log.info("Consumer 시작 topic=%s group=%s bootstrap=%s idle_exit=%s duration=%s",
             args.topic, args.group, args.bootstrap, args.idle_exit or "-", args.duration or "-")
    try:
        while not stop["flag"]:
            now = time.monotonic()
            if args.duration and now - started >= args.duration:
                break
            if args.idle_exit and now - last_msg >= args.idle_exit:
                log.info("%d초 동안 새 메시지 없음 → 종료", args.idle_exit)
                break
            batch = consumer.consume(num_messages=args.batch_size, timeout=1.0)
            msgs = []
            for m in batch:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        log.warning("Kafka 오류: %s", m.error())
                    continue
                msgs.append(m)
            if msgs:
                stats.consumed += len(msgs)
                save_batch(conn, msgs, stats)          # DB 커밋
                consumer.commit(asynchronous=False)    # 그다음 offset 커밋
                stats.batches += 1
                last_msg = time.monotonic()
            if time.monotonic() - last_report >= args.report_sec:
                log.info("진행 %s", stats.line(time.monotonic() - started))
                last_report = time.monotonic()
    finally:
        consumer.close()   # 자동 커밋 꺼져 있음 → close 가 추가로 커밋하지 않음
        conn.close()
        log.info("Consumer 종료 %s", stats.line(time.monotonic() - started))
    return stats


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="편집 이벤트 Consumer (Kafka → PostgreSQL)")
    p.add_argument("--env-file", default=".env", help="접속 정보 파일 (기본 .env)")
    p.add_argument("--bootstrap", help="Kafka 주소 (기본: KAFKA_BOOTSTRAP 또는 localhost:9092)")
    p.add_argument("--topic", help="토픽 (기본: KAFKA_TOPIC 또는 wiki.edits)")
    p.add_argument("--group", default="wiki-radar-edits-pg", help="Consumer group id")
    p.add_argument("--batch-size", type=int, default=500, help="한 번에 읽을 최대 메시지 수")
    p.add_argument("--idle-exit", type=int, default=0, help="이 시간(초) 동안 새 메시지 없으면 종료. 0이면 계속")
    p.add_argument("--duration", type=float, default=0, help="실행 시간(초). 0이면 계속")
    p.add_argument("--report-sec", type=float, default=30, help="진행 로그 주기(초)")
    p.add_argument("--pg-schema", default="public", help="PostgreSQL 스키마 (테스트용)")
    p.add_argument("--init-schema", action="store_true", help="시작할 때 db/init/001_schema.sql 실행")
    p.add_argument("--log-file", default="logs/consume_edits.log", help="로그 파일")
    a = p.parse_args(argv)
    load_env_file(Path(a.env_file))
    a.bootstrap = a.bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    a.topic = a.topic or os.environ.get("KAFKA_TOPIC", "wiki.edits")
    return a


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
