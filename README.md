# wiki-radar
위키백과 실시간 편집·조회수로 급상승 이슈를 탐지하는 데이터 파이프라인

## 1. 프로젝트 목표

- 한국어 위키백과의 **실시간 편집 기록**으로 지금 관심이 몰리는 문서(급상승 이슈)를 탐지
- 실시간 편집 건수만으로는 신호가 약하므로 **시간별 조회수**를 함께 보고 판단
- 비용 0원: 공개 데이터 + 로컬 Docker Compose 로만 구성

## 2. 데이터

| 출처 | 방식 | 주기 | 주소 · 문서 |
|---|---|---|---|
| 위키 편집 스트림 (recentchange) | 실시간 | 발생 즉시 | `https://stream.wikimedia.org/v2/stream/recentchange`  |
| 시간별 조회수 파일 (pageviews) | 배치 | 1시간 (약 2~3시간 늦게 공개) | `https://dumps.wikimedia.org/other/pageviews/`  |

- 필드 정의·품질 규칙·변환 흐름: [docs/data-spec.md](docs/data-spec.md)

### 샘플 데이터 (2026-12-08 실제 수집분)

**편집 스트림**: 일부 필드만 발췌했고, 사용자 필드는 마스킹

```json
{
  "meta": { "domain": "ko.wikipedia.org", "dt": "2026-12-08T04:44:25.290Z" },
  "type": "edit",
  "namespace": 0,
  "title": "유통 국제 스포츠 센터",
  "user": "<masked>",
  "bot": true,
  "length": { "old": 2194, "new": 2195 },
  "wiki": "kowiki"
}
```

**시간별 조회수 파일** (`pageviews-20261208-010000.gz`, 00:00~01:00 UTC 집계분): 한 줄의 구성은 `도메인코드 문서제목 조회수 응답크기`

```text
ko 문화방송 61 0
ko.m 문화방송 605 0
```

데이터를 다룰 때 지킬 점:
- 편집 스트림에는 전체 언어가 섞여 들어오므로 `wiki = kowiki`만 거름. 봇(`bot = true`)과 일반 문서가 아닌 페이지(`namespace ≠ 0`)도 제외 (수집 단계에서는 모두 저장하고 집계 단계에서 제외)
- 조회수 파일에서 `ko`(데스크톱), `ko.m`(모바일) 둘을 더해야 실제 조회수. `위키백과:대문`, `특수:검색`, `-`처럼 문서가 아닌 행은 제외
- 조회수 파일 이름의 시각은 1시간 집계 구간의 **UTC 기준 끝 시각**. 예를 들어 `pageviews-20261208-110000`은 10:00 ~ 11:00 UTC(한국 시각 19:00 ~ 20:00) 조회분이고, UTC 하루치는 당일 `010000`부터 다음 날 `000000`까지. 적재할 때는 파일 시각에서 1시간을 빼 구간 시작 시각으로 저장하고, 화면에서만 KST로 표시.
- 조회수 파일에는 도메인코드가 비어 있어 공백으로 시작하는 행이 섞여 있음. 공백 여러 개를 하나로 보는 방식으로 나누면 열이 밀리므로, 공백 한 칸 기준으로 나눔
- 조회수 파일은 띄어쓰기를 `_`로 바꿔 쓰고, 편집 스트림은 띄어쓰기를 그대로 씀. 두 데이터를 합치기 전에 제목 표기를 통일

## 3. 파이프라인 구조

- **초록 굵은 선**: 구현·실행 완료
- **회색 점선**: 아직 구현 안 함

```mermaid
flowchart LR
    S1["위키 편집 스트림<br/>실시간"] ==> E1["collect_edits.py<br/>수집기 = Producer"]
    E1 ==> F1[("data/raw/edits<br/>JSONL 원본")]
    E1 ==> K1[["Kafka<br/>wiki.edits"]]
    K1 ==> C1["consume_edits.py<br/>Consumer"]
    C1 ==> DB[("PostgreSQL<br/>edits_received · edits")]
    DB ==> SP["Spark 배치<br/>edits_hourly.py"]
    SP ==> P1[("data/curated/edits_hourly<br/>Parquet")]
    DB ==> T1["trending_edits.py<br/>급상승 문서 SQL"]
    S2["시간별 조회수 파일<br/>배치"] ==> E2["collect_pageviews.py<br/>수집기"]
    E2 ==> F2[("data/raw/pageviews<br/>JSONL.gz")]
    A1["Airflow<br/>wiki_edits_daily<br/>날짜별 실행"] ==>|"처리 날짜 전달"| SP
    A2["Airflow<br/>wiki_pageviews_daily<br/>날짜별 실행"] ==>|"24시간 받기"| E2
    F2 ==>|"load_pageviews.py"| PV[("PostgreSQL<br/>pageviews_hourly")]
    A2 ==>|"적재"| PV

    PV -.->|"편집 집계와 합치기"| V1
    P1 -.-> V1["Streamlit<br/>대시보드"]

    classDef done fill:#d1fae5,stroke:#059669,stroke-width:2px,color:#064e3b
    classDef todo fill:#f8fafc,stroke:#94a3b8,stroke-dasharray:5 5,color:#64748b
    class S1,S2,E1,E2,F1,F2,K1,C1,DB,SP,P1,T1,A1,A2,PV done
    class V1 todo
    linkStyle 0,1,2,3,4,5,6,7,8,9,10,11,12,13 stroke:#059669,stroke-width:3px
    linkStyle 14,15 stroke:#94a3b8
```

| 단계 | 기술 | 선택 이유 |
|---|---|---|
| 실시간 수집 | Python (Producer) | 편집 스트림은 줄 단위 텍스트라 일반 HTTP 스트리밍으로 읽을 수 있음. 연결이 끊기면 마지막 이벤트 ID(`Last-Event-ID`)로 이어받음 |
| 메시지 버퍼 | Kafka (KRaft 모드) | 수집과 저장을 분리해 DB가 멈춰도 이벤트가 쌓여 있고 다시 처리할 수 있음 |
| 저장 | PostgreSQL | 무료이고 SQL이 익숙함. 받은 메시지 전부(`edits_received`)와 중복을 거른 결과(`edits`)를 함께 보관 |
| 배치 집계 | Spark (PySpark, local 모드) | 스키마 지정·중복 제거·집계·날짜별 Parquet 저장을 한 작업으로 처리. 전 세계 위키로 넓혀 양이 늘어도 같은 코드로 확장 |
| 일정 관리 | Airflow 3.4 | 처리 날짜를 실행마다 넘겨 주고, 날짜별 성공·실패·재시도·다시 실행(Clear)을 화면에서 관리. 편집 집계(Spark)·조회수 적재 DAG 2개 |
| 시각화 (예정) | Streamlit | Python만으로 대시보드를 만들고 무료로 공개할 수 있음 |
| 실행 환경 | Docker Compose | Kafka · PostgreSQL · Spark 를 명령 한 번으로 실행하고 다른 사람도 그대로 재현 가능 |

- 설계 원칙
    - 수집 단계에서는 kowiki 만 거르고 나머지(봇·분류 정리·토론 문서)는 모두 저장 → 집계 단계에서 제외. 1시간 실측에서 분류 변경이 67%, 봇 비율 33% 로 집계 기준을 바꿀 가능성이 커서 원본을 남김
    - 편집자는 HMAC-SHA256 해시(`user_hash`)만 저장, 편집 요약(comment)은 저장 안 함
    - 원본 파일(`data/raw`)은 DB 적재 후에도 재처리·재전송용으로 유지
    - 시각은 모두 UTC 로 저장, KST 는 화면 표시에서만 사용
    - 문서 단위 키는 처음부터 `(wiki, page_key)` → 전 세계 위키로 넓혀도 key·인덱스·집계 단위를 바꿀 필요 없음

## 4. 진행 상황

- [x] 수집기 단독 실행 (편집 스트림·조회수 → 로컬 파일, 이어 받기·반복 실행) — 2026-12-14
- [x] Docker Compose 로 Kafka · PostgreSQL 실행 환경 구성 — 2026-12-16
- [x] 실시간 수집 (Producer → Kafka → Consumer → PostgreSQL), 다시 보낸 중복을 event_id 로 거름 — 2026-12-17
- [x] 편집 급상승 문서 찾기 SQL 초안 — 2026-12-17
- [x] Spark 배치: 중복 제거 → 문서별 1시간 집계 → Parquet — 2026-12-22 (입력 31,400 → 고유 26,246 → 7,611행, DB 집계와 불일치 0)
- [x] Airflow 로 Spark 집계를 날짜별 실행 (실행 날짜 전달, 건수 점검, 빈 날짜 실패 처리) — 2026-12-22 (날짜 3개 성공·건수 일치, 12-15 다시 실행 결과 같음, 빈 날짜 실패)
- [x] 조회수 DB 적재: Airflow 로 날짜별 24시간 받기 → PostgreSQL 적재 → 건수 점검 — 2026-12-23 (PC 실행 완료)
- [ ] 편집 집계와 조회수를 문서 × 1시간으로 합치기
- [ ] 편집·조회수를 합친 급상승 점수와 Streamlit 대시보드

## 5. 실행 방법 (PC, Git Bash)

```bash
# 1) 접속 정보 파일 만들기 → POSTGRES_PASSWORD 를 직접 정한 값으로 바꿈 (.env 는 git 제외)
cp .env.example .env

# 2) Kafka · PostgreSQL 실행 (Docker Desktop 켜 둔 상태)
docker compose up -d
docker compose ps -a               # kafka, postgres 가 healthy, kafka-init 은 exited (0)

# 3) 라이브러리 설치 (가상환경 안에서)
pip install -r requirements.txt

# 4) 수집기: 파일 + Kafka 로 동시에 저장 (터미널 1)
python collector/collect_edits.py --sink both --duration 600

# 5) Consumer: Kafka → PostgreSQL (터미널 2, 새 메시지가 15초 없으면 종료)
python consumer/consume_edits.py --idle-exit 15

# 6) 건수 확인
python tools/count_edits.py

# 7) Spark 집계 (첫 실행 때 Spark 이미지 빌드·jar 다운로드로 몇 분 걸림)
docker compose run --rm spark spark/jobs/edits_hourly.py --verify

# 8) Airflow (첫 실행 때 이미지 빌드로 몇 분 걸림) → 브라우저 http://localhost:8080
docker compose --profile airflow up -d airflow
docker compose exec airflow airflow dags trigger wiki_edits_daily --logical-date 2026-12-15T00:00:00+00:00 --run-id manual__2026-12-15

# 9) 조회수 하루치 적재 (Airflow, 파일 24개 받는 데 몇 분 걸림)
docker compose exec airflow airflow dags trigger wiki_pageviews_daily --logical-date 2026-12-15T00:00:00+00:00 --run-id manual__2026-12-15

# 10) 편집 급상승 문서
python tools/trending_edits.py
```

- PC 에 PostgreSQL 이 이미 설치돼 있으면 5432 포트가 겹침
    - Docker 를 쓸 때: `.env` 의 `PG_PORT=5433` → Docker PostgreSQL 은 5433, 설치본은 5432
    - 설치본을 쓸 때: `PG_PORT` 는 설치본 포트(보통 5432) 그대로 두고, 설치본에 `wiki` 사용자·`wiki_radar` DB 를 만든 뒤 `psql -U wiki -d wiki_radar -f db/init/001_schema.sql`
    - Consumer 시작 로그의 `DB 접속 host:port/db user=…` 로 어디에 접속하는지 확인 가능 (비밀번호는 출력 안 함)
- Spark 는 compose 안에서 `postgres:5432` 로 접속하므로 `PG_PORT` 설정과 상관없음
- `docker compose down` 하면 Kafka 토픽 내용은 지워짐 (볼륨 없음). PostgreSQL 은 `pgdata` 볼륨에 남음. 모두 지우려면 `docker compose down -v`. 중단만 할 때는 `docker compose stop`
- 테스트
    - `python -m unittest discover -s tests -v` (Kafka·DB 없이 실행. pyspark 가 없으면 Spark 테스트는 건너뜀)
    - `docker compose run --rm spark -m unittest tests.test_spark_edits_hourly -v` (Spark 테스트)
    - `docker compose exec airflow python -m unittest tests.test_airflow_dag tests.test_load_pageviews -v` (DAG 구조 테스트까지 실행, 컨테이너 안 `/opt/wiki-radar` 에서)
    - `WIKI_RADAR_IT=1 python -m unittest tests.test_kafka_pipeline -v` (실행 중인 Kafka·DB 필요, 임시 토픽·스키마를 만들고 지움)

## 6. 구성 요소

### 6.1 수집기

- `collector/collect_edits.py`: 편집 스트림 → kowiki 만 거름 → 파일(`data/raw/edits/date=YYYY-MM-DD/hour=HH.jsonl`)·Kafka 로 저장
    - 모든 저장 대상에 기록 확인(flush) 후 체크포인트(`.state/edits_checkpoint.json`) 저장 → 중단 후 다시 실행하면 그 지점부터 이어 받음
- `collector/collect_pageviews.py`: 시간별 조회수 파일 → 한국어 행만 `data/raw/pageviews/date=YYYY-MM-DD/hour=HH.jsonl.gz`
    - 백필(`--start`/`--end`), 이미 받은 시간 건너뛰기, 재시도, `--every` 반복 실행
- 실행 방법·로그: [collector/README.md](collector/README.md) (편집), [collector/README_pageviews.md](collector/README_pageviews.md) (조회수)

### 6.2 Kafka → PostgreSQL

```
collect_edits.py --sink both ──produce──▶ Kafka 토픽 wiki.edits (파티션 3) ──consume──▶ consume_edits.py ──▶ PostgreSQL
        │                                                                                          ├ edits_received (받은 메시지 전부)
        └▶ data/raw/edits/*.jsonl (원본 보관, 재전송에 사용)                                       ├ edits (event_id 기준 1건)
                                                                                                   └ edits_rejected (형식 오류)
```

| 항목 | 값 |
|---|---|
| 토픽 | `wiki.edits` (파티션 3, 복제 1, 자동 생성 끔 → `kafka-init` 이 생성) |
| key | `{wiki}:{page_key}` (예: `kowiki:서울`, 문서 제목의 공백→`_`) |
| value | 수집기 저장 레코드와 같은 JSON (UTF-8). 편집자는 해시(`user_hash`)만 포함 |
| event_id | 원본 이벤트의 `meta.id` (위키미디어가 부여한 UUID, 다시 받아도 같은 값) |
| Producer | 멱등(`enable.idempotence`) + `acks=all` |
| Consumer group | `wiki-radar-edits-pg`, 자동 커밋 끔 |
| 스키마 | `db/init/001_schema.sql` (Postgres 첫 실행 시 자동 적용) |

- **key 를 `{wiki}:{page_key}` 로 정한 이유**
    - 같은 문서의 편집이 같은 파티션에 모임 → 파티션 안에서는 순서가 보장되므로 문서별 편집 순서(rev_old → rev_new)가 유지됨
    - 다음 단계의 "문서별 편집 급증" 집계를 문서 단위로 나눠 처리 가능
    - `wiki` 를 포함한 이유: 언어가 다르면 같은 제목도 다른 문서임. 지금은 kowiki 뿐이라 `page_key` 만 쓴 것과 결과가 같지만, 전 세계로 넓혀도 key 규칙을 바꿀 필요 없음
    - `event_id` 를 key 로 쓰면 순서 보장 대상이 이벤트 1건이라 의미 없음. `wiki` 를 key 로 쓰면 kowiki 하나뿐이라 한 파티션에 몰림
    - 한계: 특정 문서에 편집이 몰리면 한 파티션에 몰릴 수 있음 (13,183건 실행에서는 파티션별 4,107~4,564건으로 고르게 분산)
- **저장 순서 (at-least-once)**
    - 수집기: Kafka 전송 확인(flush) → 그다음 체크포인트 저장. 전송 실패 시 체크포인트 갱신 안 함 → 다시 실행하면 그 지점부터 다시 보냄
    - Consumer: DB 트랜잭션 커밋 → 그다음 offset 커밋. DB 저장 전에 꺼지면 다시 켰을 때 같은 메시지를 다시 읽음
    - 따라서 누락 대신 중복이 생길 수 있음 → 중복은 DB 에서 처리 (아래 표)

| 중복 종류 | 거르는 곳 | 기준 값 |
|---|---|---|
| Producer 네트워크 재시도 | Kafka 브로커 | 멱등 Producer (PID·sequence) |
| Consumer 가 같은 메시지를 다시 읽음 | `edits_received` | (topic, partition, offset) UNIQUE |
| 같은 이벤트를 다시 보냄 (재전송·체크포인트 되돌리기) | `edits` | `event_id` PRIMARY KEY, `ON CONFLICT DO NOTHING` |

- 같은 데이터 다시 보내기: `tools/replay_edits.py` (원본 파일에서 받은 시각 구간을 골라 같은 토픽으로 재전송)
- 건수 확인: `tools/count_edits.py` (토픽 메시지 수, Consumer 처리 위치, DB 건수를 표로 출력하고 자동 점검)
- Consumer 로그 항목: `consumed` 읽은 건수, `stored` `edits_received` 에 새로 들어간 건수, `dup_offset` 같은 메시지를 다시 읽은 건수, `unique_new` 처음 보는 event_id, `dup_event` 이미 있는 event_id(다시 보낸 데이터), `rejected` 형식 오류
- 실행 기록 (13,183건 수집, 5,154건 재전송 → 보낸 18,337 / 고유 13,183): [docs/kafka-pipeline-runs.md](docs/kafka-pipeline-runs.md)

### 6.3 Spark 집계 (edits_hourly)

- **집계가 세는 것: 한국어 위키백과 본문 문서별로 1시간(UTC) 동안의 편집 수(사람·봇)와 사람 편집자 수, 바이트 변화량**
- 코드: `spark/jobs/edits_hourly.py`, 실행 이미지: `spark/Dockerfile` (Java 17 + PySpark 4.2.1)

```bash
# 전체 처리 + DB 집계와 비교
docker compose run --rm spark spark/jobs/edits_hourly.py --verify

# 날짜 지정 (UTC 날짜, 둘 다 포함) → 그 날짜 폴더만 다시 씀
docker compose run --rm spark spark/jobs/edits_hourly.py --start-date 2026-12-15 --end-date 2026-12-16

# Kafka 토픽을 입력으로 (보존 기간 7일 안의 메시지만 있음)
docker compose up -d kafka
docker compose run --rm spark spark/jobs/edits_hourly.py --source kafka

# 결과 확인: 편집 많은 순 5행 + 첫 행을 원본에서 직접 세는 SQL 출력
docker compose run --rm spark spark/jobs/show_edits_hourly.py --top 5
```

| 항목 | 값 |
|---|---|
| 입력 (기본) | PostgreSQL `edits_received` (Consumer 가 받은 메시지 전부, 다시 보낸 중복 포함). JDBC |
| 입력 (`--source kafka`) | Kafka `wiki.edits` 토픽 처음~끝 offset (배치), `spark-sql-kafka-0-10` 패키지 |
| 출력 | `data/curated/edits_hourly/event_date=YYYY-MM-DD/*.parquet` (event_time UTC 날짜 기준 폴더) |
| 규칙 위반 행 | `data/curated/edits_hourly_rejected/range=<시작>_<끝>/` (이유·Kafka 위치·원본 행. 처리 범위별 폴더, 같은 범위를 다시 돌리면 그 폴더만 교체) |
| 건수 기록 | 화면에 Markdown 표 출력 + `logs/spark_edits_hourly_report.json` (Airflow 실행은 `logs/spark_reports/edits_hourly_<날짜>.json`) |
| 입력 0건 | `--fail-if-empty` 를 주면 아무것도 쓰지 않고 종료 코드 3 (Airflow 에서 사용) |
| 중복 제거 | `event_id`(원본 `meta.id`) 기준 1건, Kafka 에 먼저 들어온(partition, offset 순) 행을 남김 |
| 다시 실행 | `mode=overwrite` + `partitionOverwriteMode=dynamic` → 이번 입력에 있는 날짜 폴더만 통째로 교체 |
| 시간대 | `spark.sql.session.timeZone=UTC` |

- **입력 스키마** (Spark 추측 안 함. 코드의 `JDBC_SCHEMA`(JDBC `customSchema`), Kafka 메시지 JSON 은 `RAW_SCHEMA` + `from_json`)

| 컬럼 | 타입 | 컬럼 | 타입 |
|---|---|---|---|
| event_id | string | user_hash | string |
| event_time | timestamp (UTC) | len_old / len_new | int |
| wiki | string | rev_old / rev_new | bigint |
| change_type | string (edit, new, log, categorize) | ingested_at | timestamp (UTC) |
| namespace | int | kafka_partition | int |
| title / page_key | string | kafka_offset | bigint |
| is_bot / is_minor | boolean | | |

- **규칙 검사** (어기면 rejected): event_id 없음, event_time 없음·형식 오류, wiki·page_key 없음, change_type 이 4종 밖, namespace·is_bot 없음
- **집계 대상**: 중복 제거 후 `namespace = 0` 이고 `change_type` 이 edit·new 인 이벤트

| 출력 컬럼 | 뜻 |
|---|---|
| hour_start | 1시간 구간 시작 (UTC) |
| wiki, page_key, title | 문서 |
| edits / human_edits / bot_edits | 편집 수 (전체 / 사람 / 봇) |
| editors | 사람 편집자 수 (`user_hash` 고유 개수) |
| is_new_page | 이 시간에 새로 만들어진 문서인지 |
| net_bytes / gross_bytes | 길이 변화 합계 / 길이 변화 절댓값 합계 |
| first_edit / last_edit | 첫·마지막 편집 시각 |
| event_date | 폴더 이름 (hour_start 의 UTC 날짜) |

- 폴더를 수집 시각이 아닌 event_time 날짜로 나눈 이유: 다시 보낸 이벤트는 수집 시각이 다름 → 수집 시각 기준이면 다른 폴더에 들어가 중복이 남음. event_time 은 다시 보내도 같아 같은 폴더·같은 키로 모임
- 집계 단위를 문서 × 1시간으로 한 이유: 시간별 조회수 파일과 같은 단위라 조회수 적재 후 그대로 합칠 수 있고, 급상승 점수(24시간·48시간 비교)도 이 표를 더해서 계산 가능
- 실행 기록·건수 표: [docs/spark-edits-hourly.md](docs/spark-edits-hourly.md)

### 6.4 Airflow 날짜별 실행 (wiki_edits_daily)

- **DAG 이름**: `wiki_edits_daily` (`airflow/dags/wiki_edits_daily.py`, 함수는 `airflow/dags/edits_daily_lib.py`)
- **task 순서**: `count_source` → `spark_edits_hourly` → `check_counts`

| task | 하는 일 | 실패 조건 |
|---|---|---|
| count_source | DB 에서 그 날짜 원본 건수를 직접 셈 (`edits_received` 전체, `edits` 고유) | DB 접속 오류 (재시도) |
| spark_edits_hourly | `spark/jobs/edits_hourly.py --start-date D --end-date D --fail-if-empty --verify` 실행 | 입력 0건 (재시도 안 함), 그 밖의 Spark 오류 (재시도) |
| check_counts | Spark 건수와 원본 건수 대조: 입력 = DB 전체, 중복 제거 후 = DB 고유, 중복 제거 후 ≤ 입력, 집계 행 > 0, 저장 행 = 집계 행, DB 집계와 불일치 0 | 하나라도 어긋나면 실패 (재시도 안 함) |

- **날짜 전달**: Airflow 실행 날짜(logical date) → `count_source`·`spark_edits_hourly` 가 UTC 날짜로 바꿈 → Spark 의 `--start-date`·`--end-date` 에 같은 값 → Spark 가 `event_time` 이 그 날짜(UTC 00:00 ~ 24:00)인 이벤트만 읽고 `event_date=D` 폴더만 다시 씀
    - 코드에 날짜를 적지 않음. 날짜 없이 실행되면 바로 실패
    - **시간대: UTC**. 저장 시각·폴더 이름이 모두 UTC 라 맞춤. 한국 날짜(KST) 하루는 UTC 두 날짜에 걸침
    - 화면에서 Trigger 할 때 logical date 를 **UTC 00:00** 으로 넣어야 함. KST 00:00 으로 넣으면 UTC 로는 전날 15:00 → 전날이 처리됨 (task 로그 첫 줄 `logical_date=… → 처리 날짜(UTC)=…` 로 확인)
- **실행 방식**: `schedule=None` → 날짜를 지정해 수동 실행 (Airflow 버전마다 정기 실행 때 넘겨 주는 날짜 기준이 달라 이번에는 수동 실행으로 고정)
- **다시 실행**: 화면에서 그 날짜 실행을 Clear → 같은 날짜로 다시 돌고 그 날짜 폴더만 교체, 다른 날짜는 그대로
- **데이터 없는 날짜**: 건너뜀(skipped)이 아니라 **실패**로 처리
    - 이유: 편집은 하루도 빠짐없이 생기므로 0건이면 수집기·Consumer 중단이나 날짜 지정 오류임 → 실행 전체를 빨간색으로 보여 바로 알아채도록 함
    - 결과 폴더를 만들거나 바꾸지 않음 → 예전에 처리한 결과가 있으면 그대로 남음
- **재시도**: 2회, 1분 간격. 입력 0건·건수 불일치는 다시 돌려도 같으므로 재시도 없이 바로 실패
- **실행 환경**: compose 의 `airflow` 서비스 (profile `airflow`)
    - `airflow standalone` (웹 화면·scheduler·dag-processor·triggerer 를 컨테이너 하나에서 실행, LocalExecutor)
    - 메타데이터 DB: 같은 PostgreSQL 안의 별도 DB `airflow` (시작할 때 없으면 만듦). 접속 주소는 `airflow/metadata_db.py` 가 환경 변수로 만들어 비밀번호를 설정 파일에 적지 않음
    - Spark 는 Airflow 컨테이너 안에서 local 모드로 실행 (이미지에 Java 17·PySpark 4.2.1 포함, `airflow/Dockerfile`)
    - spark·airflow 컨테이너 모두 uid 50000 으로 실행 → 같은 `data/`·`logs/` 폴더에 번갈아 써도 권한 문제 없음 (한쪽이 root 로 만든 폴더에 다른 쪽이 못 쓰는 문제를 겪고 통일함, [기록](docs/airflow-runs.md#3-pc-첫-실행-실패와-조치-2026-12-22))
    - 웹 화면은 로그인 없이 관리자 권한(로컬 개발용) → `127.0.0.1:8080` 으로만 열어 다른 PC 에서 접속 불가

```bash
# 시작·중지
docker compose --profile airflow up -d airflow
docker compose logs -f airflow                 # "Airflow is ready" 확인 후 http://localhost:8080
docker compose stop airflow

# 날짜를 지정해 실행 (화면의 Trigger 에서 Logical date 를 UTC 00:00 으로 넣어도 같음)
docker compose exec airflow airflow dags trigger wiki_edits_daily --logical-date 2026-12-15T00:00:00+00:00 --run-id manual__2026-12-15

# 결과 확인
docker compose exec airflow airflow dags list-runs wiki_edits_daily
docker compose exec airflow airflow tasks states-for-dag-run wiki_edits_daily manual__2026-12-15
python tools/curated_status.py                 # 날짜별 건수·Parquet 파일 ID·쓴 시각
```

- 실행 기록·건수 표: [docs/airflow-runs.md](docs/airflow-runs.md)

### 6.5 조회수 적재 (wiki_pageviews_daily)

- **적재가 세는 것: 한국어 위키백과 문서별로 1시간(UTC) 동안의 조회수 (데스크톱 + 모바일 웹), 합계 2 이상인 문서만**
- 코드: `loader/load_pageviews.py` (받기·적재·점검), DAG `airflow/dags/wiki_pageviews_daily.py`, 테이블 `db/init/002_pageviews.sql`
- **task 순서**: `fetch_pageviews` → `load_pageviews` → `check_pageviews`

| task | 하는 일 | 실패 조건 |
|---|---|---|
| fetch_pageviews | 처리 날짜 24시간의 원본 파일을 `data/raw/pageviews/` 에 확보 (없는 시간만 받음, 수집기 코드 재사용) | 아직 공개 안 된 시간이 있음 (재시도 안 함), 네트워크 오류 (재시도) |
| load_pageviews | 시간마다 한 트랜잭션으로 그 시간 행 삭제 → COPY 로 다시 넣기 → 적재 기록 갱신 | DB 오류 (재시도) |
| check_pageviews | 24시간 모두 있음, 시간마다 행 > 0, DB 행 수·조회수 = 원본 파일에서 센 값 | 하나라도 어긋남 (재시도 안 함) |

- **날짜 전달**: `wiki_edits_daily` 와 같음. logical date 의 UTC 날짜 D → hour_start D 00:00 ~ 23:00 (파일 이름 기준 D 01시 ~ D+1 00시)
- **공개 전 날짜**: 조회수 파일은 2~3시간 늦게 공개됨 → 오늘 날짜처럼 다 나오지 않은 날짜는 실패로 처리하고 공개 안 된 파일 이름을 로그에 남김. 공개 후 Clear 로 다시 실행
- **다시 실행**: 시간 단위로 지우고 다시 넣어 행이 늘지 않음. 받은 원본 파일은 다시 받지 않음
- **적재 기준 (조회수 2 이상)**: 조회수 1 인 문서가 행의 76% → 전부 넣으면 하루 약 270MB, 기준 적용 시 약 34MB. 걸러진 수는 `pageviews_load_log` 에 남기고 원본 파일은 보관 → 기준을 바꿔 다시 적재 가능
- 테이블

| 테이블 | 키 | 내용 |
|---|---|---|
| `pageviews_hourly` | (hour_start, wiki, page_key) | 문서별 1시간 조회수 (`views_desktop`, `views_mobile`, `views`) |
| `pageviews_load_log` | hour_start | 시간마다 원본 줄 수, 전체·적재 문서 수와 조회수, 적재 기준 |

- 이미 쓰던 DB 에도 적재 전에 `002_pageviews.sql` 을 실행해 테이블을 만듦 (`IF NOT EXISTS`, 되돌리기: `DROP TABLE pageviews_hourly, pageviews_load_log`)
- Airflow 없이 실행: `python loader/load_pageviews.py --date 2026-12-15` (PC 가상환경, `.env` 사용)
- 실행 기록·건수 표: [docs/pageviews-runs.md](docs/pageviews-runs.md), 필드 정의: [docs/data-spec.md](docs/data-spec.md)

### 6.6 편집 급상승 문서 찾기 (초안)

- 도구: `tools/trending_edits.py` (조회만 함, DB 변경 없음)
- 방법: 최근 24시간 편집 수를 직전 48시간 평소 편집 수와 비교해 점수를 매김
    - 대상: 본문 문서, 사람의 편집·새 문서 (봇·분류 정리·기록 제외)
    - 점수 = (최근 편집 수 − 평소 기대값) / √(평소 기대값 + 1) → 평소에도 편집이 많은 문서는 점수가 덜 오름
- 걸러내는 규칙과 이유 (2026-12-17 kowiki 데이터에서 확인)

| 규칙 (기본값) | 거르는 대상 | 실제로 본 예 |
|---|---|---|
| 편집자 3명·편집 4건 이상 | 한두 사람의 개인 작업 | - |
| 점수 2.0 이상 | 늘 편집되는 문서 | 연도 문서(11건이지만 평소 9건 → 점수 0.6), 정기 방송 문서(점수 1.2) |
| 되돌림 반복 분류: 순변화 비율 0.2 미만 **그리고** 되돌림 비중 30% 이상 | 넣고 되돌리기만 반복한 문서 → 본 순위에서 빼고 참고 표로 따로 출력 | +19/−19 를 두 번 반복한 문서(되돌림 3/4), 8.6KB 추가 후 삭제·복구·삭제한 문서(3/6) |

- 되돌림 판별: 편집 후 길이가 같은 문서의 이전 편집 전 길이와 같으면 예전 상태로 돌아간 것으로 봄 (길이 변화 0 인 편집은 제외)
    - 처음에는 순변화 비율만 봤으나, 고쳐 쓰기(추가·삭제 혼합)로 합계가 0 에 가까운 정상 문서(순변화 비율 0.02, 되돌림 1/6)까지 빠져 되돌림 비중을 함께 보도록 바꿈
    - 되돌림 반복도 관심의 신호일 수 있어(큰 내용을 두고 다툼) 버리지 않고 참고 표로 보여 줌
- 구간 길이를 1시간이 아니라 24시간으로 한 이유: 1시간에 사람의 본문 편집이 91건, 문서 53개로 흩어져 있어(문서당 1.7건) 1시간 단위로는 기준을 넘는 문서가 없었음
- 기준값은 하루치 데이터를 보고 정한 출발점 → 며칠 더 모은 뒤 실제 뉴스와 비교해 조정

```bash
python tools/trending_edits.py                                   # 기본 조건
python tools/trending_edits.py --recent-hours 6 --min-editors 2  # 더 짧은 구간
python tools/trending_edits.py --min-score -99 --min-net-ratio 0 # 점수·되돌림 규칙 끄고 비교
```

- 한계
    - 로그인하지 않은 편집자는 IP 마다 해시가 달라, 한 사람이 IP 를 바꾸면 편집자 수가 부풀려짐
    - 되돌림은 길이 변화로만 추정함 (같은 길이로 되돌리면 못 잡고, 우연히 길이가 같아지면 되돌림으로 셈). 편집 요약의 "되돌림" 여부를 수집 단계에서 참/거짓 값으로만 남기면 더 정확해짐 (편집 요약 원문은 저장하지 않음)
    - 편집은 빠른 신호, 관심도는 조회수가 더 정확함 → 조회수(`pageviews_hourly`)와 합칠 계획

## 7. 고려 사항과 앞으로 할 일

- **분석 범위**: 한국어 위키백과의 월 조회수는 4,307만 회(2026-11)이고 국내에서는 나무위키를 더 많이 사용. 따라서 이 결과는 한국 인터넷 전체가 아니라 **위키백과 이용자의 관심 흐름**으로 해석
- **개인정보**: 로그인하지 않은 편집자는 `user` 필드에 IP 주소가 들어올 수 있음. 이 필드는 원문을 저장하지 않고 해시로 변환해 저장 (구현 완료)

앞으로 할 일

- [ ] Consumer 를 실행 중에 멈췄다 다시 켜서 이어받는지 확인 (지금은 종료 후 재실행만 확인)
- [ ] 밀린 이벤트를 실시간까지 따라잡을 때까지 장시간 실행, 따라잡는 데 걸린 시간과 분당 처리량 기록
- [ ] Airflow 정기 실행: 매일 지난 날짜를 처리하고, 늦게 들어오는 이벤트를 위해 최근 며칠을 다시 처리 (며칠로 할지는 `ingested_at - event_time` 분포를 재 보고 정함)
- [ ] 급상승 SQL 을 Spark 집계 결과(edits_hourly) 기준으로 옮김
- [ ] (여유가 되면) 전 세계 위키백과로 확장
    - 이유: 한국어만으로는 양이 적다는 피드백. 1분 실측(2026-12-16 02:40 UTC): 전체 스트림 2,132건, 위키백과 본문·봇 제외 107건(18개 언어), kowiki 0건
    - 미리 해 둔 것: Kafka key·DB 인덱스·집계 단위를 (wiki, page_key) 로 정함 → 수집 필터와 조회수 언어 코드만 바꾸면 됨
    - 새로 필요한 것: 언어 간 같은 주제 연결(위키데이터 ID), 조회수 저장량 조절(전체 언어 1시간 약 43MB 압축), 대시보드 다국어 표시
