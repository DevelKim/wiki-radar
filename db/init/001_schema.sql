-- wiki-radar 편집 이벤트 스키마 (PostgreSQL 16 기준, 12 이상에서 동작)
-- Docker Compose 첫 실행 시 /docker-entrypoint-initdb.d 에서 자동 실행됨
-- 여러 번 실행해도 안전하도록 IF NOT EXISTS 사용

-- 1) Kafka에서 받은 메시지를 그대로 모두 기록
--    - 같은 이벤트를 다시 보내면 offset이 달라 새 행으로 들어감 → 저장 건수에 중복 포함
--    - 같은 Kafka 메시지(topic·partition·offset)를 Consumer가 다시 읽은 경우만 걸러냄
CREATE TABLE IF NOT EXISTS edits_received (
    id              bigserial   PRIMARY KEY,
    event_id        text        NOT NULL,          -- 원본 meta.id
    event_time      timestamptz NOT NULL,          -- 원본 meta.dt
    wiki            text        NOT NULL,
    change_type     text        NOT NULL,
    namespace       integer     NOT NULL,
    title           text        NOT NULL,
    page_key        text        NOT NULL,
    is_bot          boolean     NOT NULL,
    is_minor        boolean,
    user_hash       text,
    len_old         integer,
    len_new         integer,
    rev_old         bigint,
    rev_new         bigint,
    ingested_at     timestamptz NOT NULL,          -- 수집기가 받은 시각
    kafka_topic     text        NOT NULL,
    kafka_partition integer     NOT NULL,
    kafka_offset    bigint      NOT NULL,
    consumed_at     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT edits_received_kafka_pos UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS edits_received_event_id ON edits_received (event_id);

-- 2) event_id 기준 1건만 남긴 편집 이벤트 (중복 제거본, 집계는 이 테이블 사용)
CREATE TABLE IF NOT EXISTS edits (
    event_id        text        PRIMARY KEY,
    event_time      timestamptz NOT NULL,
    wiki            text        NOT NULL,
    change_type     text        NOT NULL,
    namespace       integer     NOT NULL,
    title           text        NOT NULL,
    page_key        text        NOT NULL,
    is_bot          boolean     NOT NULL,
    is_minor        boolean,
    user_hash       text,
    len_old         integer,
    len_new         integer,
    rev_old         bigint,
    rev_new         bigint,
    ingested_at     timestamptz NOT NULL,
    first_seen_at   timestamptz NOT NULL DEFAULT now()  -- 처음 저장된 시각
);
CREATE INDEX IF NOT EXISTS edits_event_time ON edits (event_time);
-- 문서 = (wiki, page_key). 언어가 다르면 같은 제목도 다른 문서 → 집계는 항상 wiki 를 함께 묶음
CREATE INDEX IF NOT EXISTS edits_wiki_page_time ON edits (wiki, page_key, event_time);

-- 3) 형식이 깨져 저장하지 못한 메시지
CREATE TABLE IF NOT EXISTS edits_rejected (
    id              bigserial   PRIMARY KEY,
    reason          text        NOT NULL,
    raw_value       text,
    kafka_topic     text        NOT NULL,
    kafka_partition integer     NOT NULL,
    kafka_offset    bigint      NOT NULL,
    rejected_at     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT edits_rejected_kafka_pos UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);
