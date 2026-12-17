# wiki-radar
위키백과 실시간 편집·조회수로 급상승 이슈를 탐지하는 데이터 파이프라인

## 1. 프로젝트 목표

- 한국어 위키백과의 **실시간 편집 기록**으로 지금 관심이 몰리는 문서(급상승 이슈)를 탐지
- 실시간 편집 건수만으로는 신호가 약하므로 **시간별 조회수**를 함께 보고 판단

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

## 3. 파이프라인 흐름

- **초록 굵은 선**: 실제로 실행한 경로 (2026-12-11 ~ 2026-12-14)
- **회색 점선**: 계획 단계 (아직 구현 안 함)
- Mermaid가 표시되지 않는 환경용 이미지: [docs/images/architecture_v2.png](docs/images/architecture_v2.png)

```mermaid
flowchart LR
    S1["위키 편집 스트림<br/>실시간"] ==> E1["collect_edits.py<br/>Python 수집기"]
    E1 ==> F1[("로컬 파일<br/>data/raw/edits<br/>JSONL")]
    S2["시간별 조회수 파일<br/>배치"] ==> E2["collect_pageviews.py<br/>Python 수집기 · 반복 실행"]
    E2 ==> F2[("로컬 파일<br/>data/raw/pageviews<br/>JSONL.gz")]

    E1 -.->|"Kafka 전송 추가<br/>= Producer"| K1[["Kafka"]]
    K1 -.-> C1["Consumer<br/>Python"]
    C1 -.-> DB[("PostgreSQL")]
    E2 -.->|"Airflow 태스크로 이전"| A1["Airflow<br/>매시 실행"]
    A1 -.->|"적재 · SQL 집계"| DB
    DB -.-> V1["Streamlit<br/>대시보드"]

    classDef done fill:#d1fae5,stroke:#059669,stroke-width:2px,color:#064e3b
    classDef todo fill:#f8fafc,stroke:#94a3b8,stroke-dasharray:5 5,color:#64748b
    class S1,S2,E1,E2,F1,F2 done
    class K1,C1,DB,A1,V1 todo
    linkStyle 0,1,2,3 stroke:#059669,stroke-width:3px
    linkStyle 4,5,6,7,8,9 stroke:#94a3b8
```

### 실제 실행한 경로

| 흐름 | 경로 | 실행 결과 |
|---|---|---|
| 실시간 | 편집 스트림 → `collect_edits.py` → `data/raw/edits/date=YYYY-MM-DD/hour=HH.jsonl` | 1시간 연속 수집 763건, 실패 0건, 중복 0건. 90초 정지 후 재시작 시 정지 구간 이벤트 8건 이어 받음 |
| 배치 | 조회수 파일 → `collect_pageviews.py` → `data/raw/pageviews/date=YYYY-MM-DD/hour=HH.jsonl.gz` | 파일 2개 74,083줄, 실패 0건. 재실행 시 체크포인트 다음 시간부터 이어 받음 |

- 실행 방법·로그: [collector/README.md](collector/README.md) (편집), [collector/README_pageviews.md](collector/README_pageviews.md) (조회수)
- 실행 환경: Python 3.10 이상, 표준 라이브러리만 사용, Windows(Git Bash)·Linux에서 실행

### 계획 대비 변경 사항과 이유

| 항목 | 계획 | 현재 실행 | 이유 |
|---|---|---|---|
| 실시간 버퍼 | Kafka | 로컬 파일 (JSONL) | 수집 로직(파싱·검증·이어 받기)을 먼저 단독으로 검증. Kafka 도입 시 변환 코드는 그대로 두고 저장 부분만 Kafka 전송으로 교체 |
| 이어 받기 기준 | Kafka 오프셋 | 체크포인트 파일 (`Last-Event-ID`) | Kafka 없이도 재시작 시 누락 없이 이어 받기 위함. Kafka 도입 후에도 스트림 쪽 이어 받기에는 계속 필요 |
| 저장소 | PostgreSQL | 로컬 파일 (UTC 시간 파티션) | 데이터 명세서로 필드·타입·중복 키(`event_id`)를 먼저 확정한 뒤 테이블 설계. 파일은 DB 적재 후에도 재처리용 원본으로 유지 |
| 조회수 배치 실행 | Airflow 매시 실행 | Python 수집기 `--every` 반복 | Airflow 환경 구성(1단계) 전. 백필(`--start`/`--end`), 이미 받은 시간 건너뛰기, 재시도를 수집기에 먼저 구현 → Airflow 태스크로 옮기기 쉬운 구조 |
| 필터 시점 | 수집 시 봇·비문서 제외 | 수집 시 kowiki만 거르고 나머지는 모두 저장 | 1시간 실측 결과 분류 변경(categorize)이 67%, edit의 봇 비율이 33%로 예상과 달라 집계 기준을 바꿀 가능성이 큼 → 원본을 남기고 집계 단계에서 제외 |
| 편집자 정보 | 저장 안 함 또는 해시 | HMAC-SHA256 해시만 저장 | 문서별 편집자 수는 집계에 필요하므로 해시로 저장. 편집 요약(comment)은 저장 안 함 |

### 목표 구조 (계획 유지)

1. **실시간 수집**: 편집 스트림 → Producer → Kafka → Consumer → PostgreSQL
2. **배치 적재**: Airflow가 매시간 조회수 파일을 받아, 압축을 풀지 않은 채 읽으면서 한국어 행만 적재
3. **집계**: Airflow가 매시간 SQL로 급상승 점수를 계산해 저장 → Streamlit에서 조회

### 단계별 기술과 선택 이유

| 단계 | 기술 | 선택 이유 |
|---|---|---|
| 실시간 수집 | Python (Producer) | 편집 스트림은 줄 단위 텍스트라 일반 HTTP 스트리밍으로 읽을 수 있음. 연결이 끊기면 마지막 이벤트 ID(`Last-Event-ID`)로 이어받음 |
| 메시지 버퍼 | Kafka (KRaft 모드) | 수집과 저장을 분리해 DB가 멈춰도 이벤트가 쌓여 있고 다시 처리할 수 있음 |
| 저장 | PostgreSQL | 무료이고 SQL이 익숙함. 날짜별 파티션과 인덱스로 시간 단위 조회 성능을 관리할 수 있음. Airflow 메타데이터 DB와 같은 인스턴스를 쓰되 DB는 분리 |
| 배치 · 일정 관리 | Airflow | 매시간 적재·집계 작업을 관리하고, 실패 시 재시도와 과거 구간 일괄 실행(백필)을 기본으로 제공 |
| 변환 | SQL (Airflow에서 실행) | 별도 도구 없이 시작. 모델이 늘어나면 dbt 도입을 검토 |
| 시각화 | Streamlit | Python만으로 대시보드를 만들고 무료로 공개할 수 있음 |
| 실행 환경 | Docker Compose | 전체 구성을 명령 한 번으로 실행하고 다른 사람도 그대로 재현 가능 |

## 4. 진행 계획

- [x] 0단계: 수집기 단독 실행 (편집 스트림·조회수 → 로컬 파일, 이어 받기·반복 실행) — 2026-12-14
- [ ] 1단계: Docker Compose로 Kafka · PostgreSQL · Airflow 실행 환경 구성 — Kafka · PostgreSQL 완료 (2026-12-16), Airflow 남음
- [x] 2단계: 실시간 수집 (Producer → Kafka → Consumer → PostgreSQL) — Docker Compose 로 실행, 13,183건 누락·중복 없음 확인 (2026-12-16, 6절)
- [ ] 3단계: 조회수 배치 적재 DAG (다시 실행해도 중복 없음, 백필 지원) — 다운로드·필터·백필 로직은 0단계에서 구현, DAG·DB 적재 남음
- [ ] 4단계: 급상승 점수 집계와 Streamlit 대시보드

## 5. 고려 사항

- **분석 범위**: 한국어 위키백과의 월 조회수는 4,307만 회(2026-11)이고 국내에서는 나무위키를 더 많이 사용. 따라서 이 결과는 한국 인터넷 전체가 아니라 **위키백과 이용자의 관심 흐름**으로 해석
- **개인정보**: 로그인하지 않은 편집자는 `user` 필드에 IP 주소가 들어올 수 있음. 이 필드는 원문을 저장하지 않고 해시로 변환해 저장 (구현 완료)

## 6. 수집 → Kafka → 저장

### 구성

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

### 실행 방법 (PC, Git Bash)

```bash
# 1) 접속 정보 파일 만들기 → POSTGRES_PASSWORD 를 직접 정한 값으로 바꿈 (.env 는 git 제외)
cp .env.example .env

# 2) Kafka · PostgreSQL 실행 (Docker Desktop 켜 둔 상태)
docker compose up -d
docker compose ps -a               # kafka, postgres 가 healthy, kafka-init 은 exited (0)
docker compose logs kafka-init     # "Topic: wiki.edits ... PartitionCount: 3" 확인

# 3) 라이브러리 설치
pip install -r requirements.txt

# 4) 수집기: 파일 + Kafka 로 동시에 저장 (터미널 1)
python collector/collect_edits.py --sink both --duration 600

# 5) Consumer: Kafka → PostgreSQL (터미널 2, Ctrl+C 로 종료)
python consumer/consume_edits.py

# 6) 건수 확인
docker exec -it wiki-radar-postgres psql -U wiki -d wiki_radar -c \
  "select (select count(*) from edits_received) received, (select count(*) from edits) uniq, (select count(*) from edits_rejected) rejected"
```

- PC 에 PostgreSQL 이 이미 설치돼 있으면 5432 포트가 겹침
    - Docker 를 쓸 때: `.env` 의 `PG_PORT=5433` → Docker PostgreSQL 은 5433, 설치본은 5432
    - 설치본을 쓸 때: `PG_PORT` 는 설치본 포트(보통 5432) 그대로 두고, 설치본에 `wiki` 사용자·`wiki_radar` DB 를 만든 뒤 `psql -U wiki -d wiki_radar -f db/init/001_schema.sql`
    - Consumer 시작 로그의 `DB 접속 host:port/db user=…` 로 어디에 접속하는지 확인 가능 (비밀번호는 출력 안 함)
- 수집기 로그의 `sent=` 는 브로커가 저장을 확인한 건수
- Consumer 로그 항목
    - `consumed`: Kafka 에서 읽은 건수
    - `stored`: `edits_received` 에 새로 들어간 건수
    - `dup_offset`: 같은 Kafka 메시지를 다시 읽어 건너뛴 건수
    - `unique_new`: `edits` 에 새로 들어간 건수 (처음 보는 event_id)
    - `dup_event`: 이미 있는 event_id (다시 보낸 데이터)
    - `rejected`: 형식 오류
- `docker compose down` 하면 Kafka 토픽 내용은 지워짐 (볼륨 없음). PostgreSQL 은 `pgdata` 볼륨에 남음. 모두 지우려면 `docker compose down -v`
- 테스트
    - `python -m unittest discover -s tests -v` (Kafka·DB 없이 실행, 통합 테스트는 건너뜀)
    - `WIKI_RADAR_IT=1 python -m unittest tests.test_kafka_pipeline -v` (실행 중인 Kafka·DB 필요, 임시 토픽·스키마를 만들고 지움)

### 실제로 돌려 본 것 (2026-12-16, Windows PC + Docker Compose)

- 환경: Windows PC, Docker Desktop, `docker-compose.yml` 그대로 사용 (Kafka 3.9.1 KRaft 단일 노드, PostgreSQL 16), Python 3.13
- 실제 편집 스트림 → Kafka → PostgreSQL, 수집기는 `--sink both` (파일 + Kafka)

| 실행 (KST) | 방식 | 수집기 sent | Consumer consumed | edits_received | edits (고유) |
|---|---|---|---|---|---|
| 수집 1 (17:07~17:13) | 12-14 수집의 체크포인트부터 이어 받기, 410초에 Ctrl+C 로 종료 | 5,154 | - | - | - |
| 수집 2 (17:14~17:24) | 수집 1 체크포인트부터 이어 받기, 600초 | 8,029 | - | - | - |
| Consumer (17:14~17:24) | 수집 1 종료 후 시작, 수집 2 와 동시 실행 | - | 13,183 | 13,183 | 13,183 |
| **합계** | | **13,183** | **13,183** | **13,183** | **13,183** |

- 보낸 건수 = 읽은 건수 = 저장 건수 = 고유 건수 = 파일 저장 13,183줄(`ingested_at` 기준) → 누락·중복 없음
- Consumer 를 수집 1 이 끝난 뒤에 켰지만 수집 1 의 5,154건까지 모두 받음 → 메시지가 Kafka 에 남아 있어 Consumer 가 늦게 켜져도 처음부터 처리
- 수집 1 을 Ctrl+C 로 중단 → 저장·체크포인트 기록 후 종료, 수집 2 가 그 지점부터 이어 받음 → 두 실행 사이 중복 0건 (고유 건수 = 보낸 건수)
- 파티션 분포: 0번 4,564건(1,991문서), 1번 4,512건(2,004문서), 2번 4,107건(1,997문서) → 고르게 분산
- **밀린 이벤트를 몰아 받음 (Kafka 를 쓰는 이유의 근거)**
    - 12-14 수집 종료 지점의 체크포인트부터 이어 받아, 이벤트 시각 12-14 15:26 ~ 12-15 17:40 KST (약 26시간치)를 17분 동안 받음
    - 저장 속도 분당 754~803건 → 평소(12-14 1시간 실측 분당 12.7건)의 약 60배
    - 몰려 들어온 메시지를 Kafka 가 받아 두고 Consumer 가 529번에 나눠 DB 에 저장 → 수집 속도와 저장 속도를 분리
    - 종료 시점에도 실시간보다 약 24시간 늦은 상태 → 실시간까지 따라잡으려면 더 오래 실행 필요
- 통합 테스트(`test_resend_and_restart`): 20건 전송 → 앞 10건 재전송 + 형식 오류 1건 → Consumer 재시작
    - 결과: 보낸 30 / `edits_received` 30 / 고유 20 / `edits` 20 / 거부 1 → 재전송 중복이 `edits` 에서 걸러짐
    - 같은 문서(wiki, page_key)가 한 파티션에만 들어가는지도 이 테스트에서 확인
- 실행 로그: `samples/kafka_collect_run.log`, `samples/kafka_consume_run.log` (위 실행의 로그 발췌)

### 같은 데이터 다시 보내기

- 방법: 저장해 둔 원본 재전송 (`tools/replay_edits.py`)
    - 수집기가 `--sink both` 로 남긴 파일에서 받은 시각(`ingested_at`) 구간을 골라 같은 토픽으로 다시 보냄
    - 파일 한 줄 = 처음 보낸 메시지 값과 같은 JSON → event_id·key 가 처음과 같음
    - 다른 방법(체크포인트 되돌리기): `.state/edits_checkpoint.json` 을 예전 것으로 바꾸고 수집기를 다시 실행 → 원본 스트림에서 같은 구간을 다시 받음. 스트림 보존 기간 안에서만 가능하고 구간을 정확히 고르기 어려워 재전송 방식을 선택
- 건수 집계: `tools/count_edits.py`
    - 보낸 건수 = 토픽에 쌓인 메시지 수 (처음 보낸 것 + 다시 보낸 것). Kafka 보존 기간(기본 7일)이 지나 지워진 메시지가 없을 때만 정확함
    - 저장 건수 = `edits_received` 행 수, 고유 건수 = `edits_received` 의 event_id 고유 개수
    - 결과를 Markdown 표로 출력하고, "보낸 건수 > 고유 건수" 등을 자동 점검

```bash
# 0) 재전송 전 건수 (Consumer 가 다 처리한 상태인지: 남음 0)
python tools/count_edits.py --label "재전송 전"

# 1) 수집 1 구간(2026-12-16 17:07~17:14 KST)에 받은 것만 골라 건수 확인 (전송 안 함)
python tools/replay_edits.py --from 2026-12-16T17:07:00+09:00 --to 2026-12-16T17:14:00+09:00 --dry-run

# 2) 같은 구간 재전송
python tools/replay_edits.py --from 2026-12-16T17:07:00+09:00 --to 2026-12-16T17:14:00+09:00

# 3) Consumer 로 저장 (새 메시지가 15초 동안 없으면 종료)
python consumer/consume_edits.py --idle-exit 15

# 4) 처음 보낸 것 + 다시 보낸 것 합계
python tools/count_edits.py --label "처음 보냄 + 다시 보냄"
```

- Consumer 로그에서 다시 보낸 메시지는 `dup_event` 로 셈 (이미 있는 event_id)

#### 실행 결과 (2026-12-17, Windows PC + Docker Compose)

- 재전송 구간: 수집 1 (2026-12-16 17:07~17:14 KST 에 받은 것). 원본 파일 52개 23,139줄 중 5,154줄 선택, 형식 오류 0
- 재전송 1.1초에 5,154건 전송 확인, Consumer 는 `consumed=5154 unique_new=0 dup_event=5154` (모두 이미 있는 event_id)

| 구분 | 보낸 건수 (토픽 메시지) | 저장 건수 (`edits_received`) | 고유 건수 (event_id) | `edits` 행 수 |
|---|---|---|---|---|
| 처음 보냄 (2026-12-16 수집 1·2) | 13,183 | 13,183 | 13,183 | 13,183 |
| 다시 보냄 (수집 1 구간) | 5,154 | 5,154 | 0 (새 event_id 없음) | 0 |
| **합계** | **18,337** | **18,337** | **13,183** | **13,183** |

- 보낸 건수(18,337) > 고유 건수(13,183) → 과제 조건 충족
- 보낸 건수 = 저장 건수 → Consumer 가 다시 보낸 메시지까지 빠짐없이 받음 (거부 0, 처리 남음 0)
- 저장 건수(`edits_received`)에는 중복 5,154건이 포함되고, 분석용 `edits` 는 고유 건수와 같은 13,183건 → event_id 중복 제거 동작 확인
- 파티션별 메시지: 0번 6,352 / 1번 6,187 / 2번 5,798 (처음 보냄 4,564 / 4,512 / 4,107 에서 같은 key 규칙으로 늘어남)

### 중복을 거르는 곳

- **PostgreSQL `edits` 테이블에서 원본 이벤트 ID(`event_id` = `meta.id`)로 거름** (`PRIMARY KEY` + `INSERT ... ON CONFLICT (event_id) DO NOTHING`)
- 받은 메시지는 `edits_received` 에 모두 남겨 보낸·저장 건수를 비교하고, 분석은 중복이 없는 `edits` 를 사용 → 저장 건수(`edits`) = 고유 건수
- Kafka(멱등 Producer)는 네트워크 재시도 중복만 막고, 일부러 다시 보낸 메시지는 막지 않음 → 최종 중복 제거는 DB 에서 담당 (위 "중복 종류" 표 참고)

### 앞으로 할 일

- [ ] Consumer 를 실행 중에 멈췄다 다시 켜서 이어받는지 확인 (지금은 종료 후 재실행만 확인)
- [ ] 밀린 이벤트를 실시간까지 따라잡을 때까지 장시간 실행, 따라잡는 데 걸린 시간과 분당 처리량 기록
- [ ] (여유가 되면) 전 세계 위키백과로 확장
    - 이유: 한국어만으로는 양이 적다는 피드백. 1분 실측(2026-12-16 02:40 UTC): 전체 스트림 2,132건, 위키백과 본문·봇 제외 107건(18개 언어), kowiki 0건
    - 미리 해 둔 것: Kafka key·DB 인덱스·집계 단위를 (wiki, page_key) 로 정함 → 수집 필터와 조회수 언어 코드만 바꾸면 됨
    - 새로 필요한 것: 언어 간 같은 주제 연결(위키데이터 ID), 조회수 저장량 조절(전체 언어 1시간 약 43MB 압축), 대시보드 다국어 표시

## 7. 편집 급상승 문서 찾기 (초안)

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
    - 편집은 빠른 신호, 관심도는 조회수가 더 정확함 → 조회수 DB 적재 후 두 신호를 합칠 계획 (4단계)
