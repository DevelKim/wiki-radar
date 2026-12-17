"""
편집 이벤트 건수 집계: Kafka 토픽 · Consumer 처리 위치 · PostgreSQL 을 한 번에 비교

- 보낸 건수: 토픽 파티션별 (끝 offset − 시작 offset) 합
    - 처음 보낸 것과 다시 보낸 것이 모두 포함됨 (같은 이벤트도 보낼 때마다 새 메시지)
    - 보존 기간이 지나 지워진 메시지가 없을 때만 정확함 (기본 보존 7일)
- Consumer 처리: group 이 커밋한 offset 합, 남은 건수(lag)
- 저장 건수: edits_received 행 수 (받은 메시지 전부)
- 고유 건수: edits_received 의 event_id 고유 개수
- edits 행 수: event_id 기준 중복 제거본 → 고유 건수와 같아야 함
- 결과를 Markdown 표로 출력 → README 에 그대로 붙일 수 있음

실행 예:
    python tools/count_edits.py
    python tools/count_edits.py --label "처음 보냄 + 다시 보냄"
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "consumer"))

import consume_edits  # noqa: E402  (load_env_file, pg_connect 재사용)

DB_SQL = """
select (select count(*) from edits_received)                  as received,
       (select count(distinct event_id) from edits_received)  as unique_events,
       (select count(*) from edits)                           as edits_rows,
       (select count(*) from edits_rejected)                  as rejected
"""


def kafka_counts(bootstrap: str, topic: str, group: str) -> dict:
    """파티션별 시작·끝 offset 과 group 커밋 offset"""
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False})
    try:
        md = c.list_topics(topic, timeout=10)
        if topic not in md.topics or md.topics[topic].error is not None:
            raise SystemExit(f"토픽 없음: {topic}")
        parts = sorted(md.topics[topic].partitions)
        committed = {tp.partition: tp.offset for tp in
                     c.committed([TopicPartition(topic, p) for p in parts], timeout=10)}
        rows = []
        for p in parts:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            done = committed.get(p, -1)
            done = done if done >= 0 else lo        # 커밋 없음 → 아직 처리 안 함
            rows.append({"partition": p, "messages": hi - lo, "consumed": done - lo, "lag": hi - done})
        return {"partitions": rows,
                "messages": sum(r["messages"] for r in rows),
                "consumed": sum(r["consumed"] for r in rows),
                "lag": sum(r["lag"] for r in rows)}
    finally:
        c.close()


def db_counts(schema: str) -> dict:
    conn = consume_edits.pg_connect(schema)
    try:
        row = conn.execute(DB_SQL).fetchone()
    finally:
        conn.close()
    return dict(zip(["received", "unique_events", "edits_rows", "rejected"], row))


def to_markdown(label: str, k: dict, d: dict) -> str:
    """요약 표 + 파티션별 표 (Markdown)"""
    fmt = "{:,}".format
    lines = [
        "| 구분 | 보낸 건수 (토픽 메시지) | Consumer 처리 | 저장 건수 (edits_received) | 고유 건수 (event_id) | edits 행 수 | 거부 |",
        "|---|---|---|---|---|---|---|",
        f"| {label} | {fmt(k['messages'])} | {fmt(k['consumed'])} (남음 {fmt(k['lag'])}) | "
        f"{fmt(d['received'])} | {fmt(d['unique_events'])} | {fmt(d['edits_rows'])} | {fmt(d['rejected'])} |",
        "",
        "| 파티션 | 메시지 | 처리 | 남음 |",
        "|---|---|---|---|",
    ]
    lines += [f"| {r['partition']} | {fmt(r['messages'])} | {fmt(r['consumed'])} | {fmt(r['lag'])} |"
              for r in k["partitions"]]
    return "\n".join(lines)


def checks(k: dict, d: dict) -> list[str]:
    """과제 조건과 정합성 점검 결과 (개조식 문장)"""
    out = []
    ok = k["messages"] > d["unique_events"]
    out.append(f"- 보낸 건수 > 고유 건수: {'충족' if ok else '미충족'} "
               f"({k['messages']:,} vs {d['unique_events']:,})")
    if k["lag"] == 0:
        same = k["messages"] == d["received"] + d["rejected"]
        out.append(f"- 보낸 건수 = 저장 + 거부: {'일치' if same else '불일치 → 확인 필요'}")
    else:
        out.append(f"- Consumer 가 아직 {k['lag']:,}건 처리 전 → 끝난 뒤 다시 집계")
    out.append(f"- edits 행 수 = 고유 건수: {'일치' if d['edits_rows'] == d['unique_events'] else '불일치 → 확인 필요'}")
    return out


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Kafka·DB 편집 이벤트 건수 비교")
    p.add_argument("--env-file", default=".env", help="접속 정보 파일 (기본 .env)")
    p.add_argument("--bootstrap", help="Kafka 주소 (기본: KAFKA_BOOTSTRAP 또는 localhost:9092)")
    p.add_argument("--topic", help="토픽 (기본: KAFKA_TOPIC 또는 wiki.edits)")
    p.add_argument("--group", default="wiki-radar-edits-pg", help="처리 위치를 볼 Consumer group")
    p.add_argument("--pg-schema", default="public", help="PostgreSQL 스키마")
    p.add_argument("--label", default="합계", help="표의 구분 칸에 넣을 이름")
    a = p.parse_args(argv)
    consume_edits.load_env_file(Path(a.env_file))
    a.bootstrap = a.bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    a.topic = a.topic or os.environ.get("KAFKA_TOPIC", "wiki.edits")
    return a


if __name__ == "__main__":
    a = parse_args()
    k = kafka_counts(a.bootstrap, a.topic, a.group)
    d = db_counts(a.pg_schema)
    print(to_markdown(a.label, k, d))
    print()
    print("\n".join(checks(k, d)))
