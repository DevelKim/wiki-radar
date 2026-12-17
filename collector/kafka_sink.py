"""
Kafka 전송(Producer) 공통 모듈

- 수집기(collect_edits.py)와 재전송 도구(tools/replay_edits.py)가 함께 사용
- key = "{wiki}:{page_key}" (예: kowiki:서울) → 같은 문서의 편집은 같은 파티션에 순서대로 쌓임
    - 언어가 다르면 같은 제목도 다른 문서 → wiki 를 key 에 포함 (전 세계 확장 대비)
- 멱등 Producer(enable.idempotence) + acks=all → 네트워크 재시도 때문에 생기는 중복은 브로커가 막음
    - 같은 데이터를 일부러 다시 보내는 중복은 막지 않음 → Consumer·DB 에서 event_id 로 처리
- 전송 실패가 한 번이라도 생기면 broken 상태가 되고 flush() 가 예외를 냄
    - 수집기는 이때 체크포인트를 저장하지 않음 → 다시 실행하면 실패 지점부터 다시 보냄
- confluent-kafka 필요 (requirements.txt)
"""

from __future__ import annotations

import json
from datetime import datetime

DEFAULT_TOPIC = "wiki.edits"


def message_key(record: dict) -> bytes:
    """메시지 key: {wiki}:{page_key} (UTF-8)"""
    return f"{record['wiki']}:{record['page_key']}".encode("utf-8")


class KafkaDeliveryError(Exception):
    """Kafka 전송 확인 실패"""


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str = DEFAULT_TOPIC,
                 client_id: str = "wiki-radar-collector", producer=None):
        if producer is None:
            from confluent_kafka import Producer  # 파일 저장 모드에서는 설치 안 해도 되도록 지연 import
            producer = Producer({
                "bootstrap.servers": bootstrap,
                "client.id": client_id,
                "enable.idempotence": True,     # 재시도 중복 방지, acks=all 자동 적용
                "acks": "all",
                "linger.ms": 20,                # 20ms 모아서 보냄
                "message.timeout.ms": 60000,    # 1분 안에 전송 확인 못 하면 실패 처리
            })
        self.producer = producer
        self.topic = topic
        self.produced = 0     # produce() 호출 건수
        self.delivered = 0    # 브로커가 저장 확인한 건수 (= 보낸 건수)
        self.failed = 0       # 전송 실패 건수
        self.broken = False
        self.last_error: str | None = None

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            self.broken = True
            self.last_error = str(err)
        else:
            self.delivered += 1

    def write(self, record: dict, dt: datetime | None = None) -> None:
        """레코드 1건 전송 (PartitionWriter.write 와 같은 모양)"""
        value = json.dumps(record, ensure_ascii=False).encode("utf-8")
        key = message_key(record)
        while True:
            try:
                self.producer.produce(self.topic, key=key, value=value, on_delivery=self._on_delivery)
                break
            except BufferError:
                # 내부 전송 대기열이 가득 참 → 전송 확인을 처리하며 잠시 대기
                self.producer.poll(0.5)
        self.producer.poll(0)  # 도착한 전송 확인 콜백 처리
        self.produced += 1

    def flush(self, timeout: float = 30) -> None:
        """대기 중인 메시지 전송 확인까지 기다림. 실패가 있었으면 KafkaDeliveryError"""
        remaining = self.producer.flush(timeout)
        if remaining:
            self.broken = True
            self.last_error = f"{remaining}건 전송 확인 못 함 (timeout {timeout}s)"
        if self.broken:
            raise KafkaDeliveryError(self.last_error)

    def close(self) -> None:
        self.flush()
