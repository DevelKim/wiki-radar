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
- [ ] 1단계: Docker Compose로 Kafka · PostgreSQL · Airflow 실행 환경 구성
- [ ] 2단계: 실시간 수집 (Producer → Kafka → Consumer → PostgreSQL) — 수집·변환 로직은 0단계에서 구현, Kafka 연결 남음
- [ ] 3단계: 조회수 배치 적재 DAG (다시 실행해도 중복 없음, 백필 지원) — 다운로드·필터·백필 로직은 0단계에서 구현, DAG·DB 적재 남음
- [ ] 4단계: 급상승 점수 집계와 Streamlit 대시보드

## 5. 고려 사항

- **분석 범위**: 한국어 위키백과의 월 조회수는 4,307만 회(2026-11)이고 국내에서는 나무위키를 더 많이 사용. 따라서 이 결과는 한국 인터넷 전체가 아니라 **위키백과 이용자의 관심 흐름**으로 해석
- **개인정보**: 로그인하지 않은 편집자는 `user` 필드에 IP 주소가 들어올 수 있음. 이 필드는 원문을 저장하지 않고 해시로 변환해 저장 (구현 완료)
