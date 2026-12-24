# 데이터 명세서: 위키백과 편집 이벤트 · 시간별 조회수

- A. 편집 이벤트 (raw_edits): 1~4절
- B. 시간별 조회수 (raw_pageviews): 5~8절
- 공통: 출처·보안·보관 9절

---

# A. 편집 이벤트 (raw_edits)

## 1. 데이터 사전

### 예시 1건 (실제 수집, 2026-12-11)

```json
{
  "event_id": "4b19b288-3d95-4fe2-b85c-2d2e8c20c5b4",
  "event_time": "2026-12-11T05:25:24.006Z",
  "wiki": "kowiki",
  "change_type": "edit",
  "namespace": 0,
  "title": "데브레첸 VSC",
  "page_key": "데브레첸_VSC",
  "is_bot": false,
  "is_minor": false,
  "user_hash": "aceb323d5615e604",
  "len_old": 4762,
  "len_new": 4854,
  "rev_old": 41839381,
  "rev_new": 42970408,
  "ingested_at": "2026-12-11T05:25:24+00:00"
}
```

### 필드 정의

| 필드 | 타입 | 설명 | 필수 | 원본 필드 |
|---|---|---|---|---|
| `event_id` | string (UUID) | 이벤트 고유 ID. **중복 구분 키** | 필수 | `meta.id` |
| `event_time` | string (ISO 8601, UTC, 밀리초) | 이벤트 발생 시각 | 필수 | `meta.dt` |
| `wiki` | string | 위키 식별자. 현재는 항상 `kowiki` | 필수 | `wiki` |
| `change_type` | string | 변경 종류: `edit` 수정, `new` 새 문서, `log` 로그, `categorize` 분류 변경 | 필수 | `type` |
| `namespace` | integer | 문서 공간. 0 일반 문서, 10 틀, 14 분류 등 | 필수 | `namespace` |
| `title` | string | 문서 제목 (띄어쓰기는 공백) | 필수 | `title` |
| `page_key` | string | 조회수 데이터와 합치기 위한 키 (공백 → `_`) | 필수 | `title`에서 생성 |
| `is_bot` | boolean | 봇 계정의 편집 여부 | 필수 | `bot` |
| `is_minor` | boolean / null | 사소한 편집 표시. `categorize`·`log`는 null | 선택 | `minor` |
| `user_hash` | string (16자리 hex) / null | 편집자 이름의 HMAC-SHA256 해시 앞 16자리 | 선택 | `user` |
| `len_old` | integer / null | 편집 전 문서 크기 (바이트). `new`는 null | 선택 | `length.old` |
| `len_new` | integer / null | 편집 후 문서 크기 (바이트) | 선택 | `length.new` |
| `rev_old` | integer / null | 편집 전 판 번호. `new`는 null | 선택 | `revision.old` |
| `rev_new` | integer / null | 편집 후 판 번호 | 선택 | `revision.new` |
| `ingested_at` | string (ISO 8601, UTC, 밀리초) | 수집기가 이벤트를 받은 시각. 수집기 PC 시계 기준 | 필수 | 수집기가 추가 |

**종류별 null 패턴 (2026-12-14 1시간 수집 763건 기준)**

| change_type (건수) | is_minor | len_old / rev_old | len_new / rev_new | user_hash |
|---|---|---|---|---|
| edit (204) | 값 있음 | 값 있음 | 값 있음 | 값 있음 |
| new (14) | 값 있음 | **null** | 값 있음 | 값 있음 |
| categorize (514) | **null** | **null** | **null** | 값 있음 |
| log (31) | **null** | **null** | **null** | 값 있음 |

종류마다 100% 또는 0%로 딱 나뉨. 즉 null 여부는 데이터 누락이 아니라 **종류에 따라 정해지는 구조**임.

---

## 2. 발생과 식별

### 발생 빈도와 양: 1시간 연속 수집

| 항목 | 값 |
|---|---|
| 총 건수 | 763 |
| 분당 평균 | 12.9 |
| 분당 중앙값 / 최소 / 최대 | 11 / 0 / 39 |
| 이벤트가 0건인 분 | 2분 |
| 레코드 1건 평균 크기 | 449 바이트 |
| 1시간 파일 크기 | 334.8 KB |
| 하루 추정 | 약 18,600건, 약 8 MB (**추정**: 오후 1시간 × 24) |

- 분당 건수는 고르지 않고 **몰려서** 들어옴(최대 39건, 0건인 분도 2분). 분류 변경(categorize)은 문서 하나를 고칠 때 분류 여러 개에 한꺼번에 생기기 때문으로 보임.
- 하루 추정치는 한 시간대만 보고 계산함. 새벽·저녁의 차이는 반영되지 않아 **미확인**임.

### 종류·문서 공간 분포 (763건)

| change_type | 건수 | 비율 | 그중 봇 |
|---|---|---|---|
| categorize | 514 | 67.4% | 10 (1.9%) |
| edit | 204 | 26.7% | 68 (33.3%) |
| log | 31 | 4.1% | 0 (0.0%) |
| new | 14 | 1.8% | 6 (42.9%) |
| **합계** | **763** | 100% | **84 (11.0%)** |

| namespace | 이름 | 건수 | 비율 |
|---|---|---|---|
| 14 | 분류 | 518 | 67.9% |
| 0 | 일반 문서 | 183 | 24.0% |
| 1 | 토론 | 29 | 3.8% |
| 2 | 사용자 | 15 | 2.0% |
| 기타 (10, 4, 118, 6) | 틀·위키백과·초안·파일 | 18 | 2.4% |

- **전체의 3분의 2가 분류 변경임.** 급상승 탐지에 쓰는 "일반 문서의 edit·new"는 전체의 4분의 1 이하임.
- **봇 비율은 종류마다 크게 다름.** 전체로 보면 11%지만, 실제 내용 편집(edit)만 보면 3건 중 1건이 봇임. 봇 필터는 edit 기준으로 판단해야 함.
- 같은 1시간 동안 한 문서가 11번 편집된 경우가 있었음. 급상승 신호가 실제로 나타난다는 근거임.

### 같은 기록을 구분하는 필드

| 필드 | 역할 |
|---|---|
| `event_id` | **기본 식별자.** 이벤트마다 고유한 UUID. 재시작·재연결 때 같은 이벤트가 다시 들어오면 같은 값이므로 중복 제거 키로 사용 |
| `rev_new` | 문서 판 번호. edit·new에서만 값이 있어서 식별자로 쓰기에는 부족함 |
| `title` + `event_time` | 같은 문서를 1초 안에 여러 번 편집할 수 있어서 식별자로 쓰지 않음 |

수집기는 at-least-once 방식임. 강제 종료처럼 체크포인트 저장 직전에 꺼지면 같은 `event_id`가 다시 저장될 수 있음. 중복 제거는 DB 적재 단계에서 `event_id` 기본키로 처리할 예정이며, 아직 구현하지 않음.

---

## 3. 품질 규칙

### 수집기에 구현된 규칙 (`transform()`)

| 대상 | 규칙 | 어기면 |
|---|---|---|
| 원본 전체 | JSON으로 읽을 수 있어야 함 | 저장하지 않음. `data/rejected/`에 사유와 원문 앞 2,000자 기록, `failed` +1 |
| `meta.id` | 비어 있으면 안 됨 | 위와 같음 (사유: `missing meta.id`) |
| `meta.dt` | ISO 8601 날짜 형식이어야 함 | 위와 같음 (사유: `invalid meta.dt`) |
| `title` | 문자열이고, 공백만 있으면 안 됨 | 위와 같음 (사유: `missing title`) |
| `type` | `edit`, `new`, `log`, `categorize` 중 하나 | 위와 같음 (사유: `unknown type`) |
| `namespace` | 정수 | 위와 같음 (사유: `invalid namespace`) |
| `bot` | true 또는 false | 위와 같음 (사유: `missing bot flag`) |

- **실제 실행 결과**: 1시간 수집(763건)을 포함해 지금까지 실제 스트림에서는 실패 0건이었음.
- 규칙 위반 처리는 합성 데이터 테스트로 확인함. 깨진 JSON과 제목 없는 이벤트를 넣었을 때 `rejected`로 분리됨.
- 실패 건은 버리지 않고 `rejected`에 남김. 규칙이 너무 엄격했다고 판단되면 원본으로 다시 처리할 수 있게 하기 위함.

### 아직 구현하지 않은 규칙 (DB 적재 단계 예정)

| 규칙 | 어기면 (예정) |
|---|---|
| `event_id` 중복 없음 | 나중에 들어온 건을 무시 (`ON CONFLICT DO NOTHING`) |
| `len_old`, `len_new` ≥ 0 | 경고 로그만 남기고 저장 |
| `event_time`이 `ingested_at`보다 미래가 아님 (허용 오차 1분) | 경고 로그만 남기고 저장 |

---

## 4. 변환 흐름

```
EventStreams (SSE)                          원본 1건 = 최상위 필드 20개 (meta 안쪽 9개 별도)
   │
   ├─ ① JSON 파싱 실패 ──────────────────→ data/rejected/edits/
   ├─ ② wiki ≠ kowiki → 건너뜀 (저장 안 함)
   ├─ (--keep-raw 시) 원본 문자열 그대로 → data/landing/edits/
   ├─ ③ 품질 규칙 위반 ───────────────────→ data/rejected/edits/
   └─ ④ 변환 ─────────────────────────────→ data/raw/edits/date=YYYY-MM-DD/hour=HH.jsonl
```

### ④ 변환 내용

| 원본 | 저장 | 변환 |
|---|---|---|
| `meta.id` | `event_id` | 이름만 바꿈 |
| `meta.dt` | `event_time` | UTC 밀리초 3자리, `Z` 표기로 형식 통일 |
| `type`, `bot`, `minor` | `change_type`, `is_bot`, `is_minor` | 이름만 바꿈 |
| `title` | `title`, `page_key` | `page_key`는 공백을 `_`로 바꿔 새로 만듦 |
| `user` | `user_hash` | HMAC-SHA256 해시 앞 16자리. **원문은 저장하지 않음** |
| `length.old/new`, `revision.old/new` | `len_old/new`, `rev_old/new` | 중첩 구조를 평평하게 펼침 |
| (없음) | `ingested_at` | 수집기가 받은 시각 추가 |
| `wiki`, `namespace` | `wiki`, `namespace` | 그대로 |
| `comment`, `parsedcomment` | (버림) | 개인정보가 섞일 수 있음 |
| `meta.uri`, `title_url`, `notify_url`, `server_*` | (버림) | 다른 필드로 다시 만들 수 있음 |
| `meta.topic`, `meta.partition`, `meta.offset`, `meta.request_id`, `id`, `timestamp`, `$schema` | (버림) | 스트림 내부 정보. `timestamp`는 초 단위 변경 시각으로, 확인한 1건에서 `meta.dt`보다 약 1초 빨랐음. 시간 기준은 `meta.dt` 하나로 통일 |

### 저장 형식
- **JSON Lines**: 한 줄에 레코드 1건, UTF-8.
- **파티션**: 이벤트 시각(UTC) 기준으로 날짜·시간 폴더를 나눔. 예: `date=2026-12-11/hour=05.jsonl`
- 한국 시간으로 바꾸는 작업은 저장 단계에서 하지 않음. 집계·시각화 단계에서 처리함.

---

# B. 시간별 조회수 (raw_pageviews)

- 대상: `collector/collect_pageviews.py`가 저장한 **한국어 위키백과 시간별 조회수** (`data/raw/pageviews/`)
- 원본: 위키미디어가 1시간마다 공개하는 조회수 파일 (`pageviews-YYYYMMDD-HH0000.gz`)

## 5. 데이터 사전

### 예시 1건 (실제 수집, 2026-12-14)

```json
{
  "hour_start": "2026-12-14T02:00:00Z",
  "domain_code": "ko.m",
  "access": "mobile-web",
  "page_key": "대한민국",
  "title": "대한민국",
  "views": 48,
  "source_file": "pageviews-20261214-030000.gz",
  "ingested_at": "2026-12-14T07:00:29.879Z"
}
```

### 원본 형식

- 한 줄에 문서 1개, 공백으로 구분한 4개 필드
- 예: `ko.m 대한민국 48 0`

| 순서 | 원본 필드 | 예 | 설명 |
|---|---|---|---|
| 1 | 도메인 코드 | `ko.m` | 위키와 접속 경로. `ko` 데스크톱, `ko.m` 모바일 웹 |
| 2 | 문서 제목 | `대한민국` | 띄어쓰기는 `_` |
| 3 | 조회수 | `48` | 해당 1시간 동안의 조회수 |
| 4 | 응답 크기 | `0` | 항상 0 → 버림 |

### 필드 정의

| 필드 | 타입 | 설명 | 필수 | 원본 필드 |
|---|---|---|---|---|
| `hour_start` | string (ISO 8601, UTC, 초) | 집계 구간 시작 시각. 구간은 `hour_start` ~ `hour_start + 1시간` | 필수 | 파일 이름 시각 − 1시간 |
| `domain_code` | string | `ko` 또는 `ko.m` | 필수 | 1번째 필드 |
| `access` | string | 접속 경로: `desktop`, `mobile-web` | 필수 | `domain_code`에서 생성 |
| `page_key` | string | 문서 제목 원본 그대로 (띄어쓰기 = `_`). **편집 데이터 `page_key`와 같은 형식** | 필수 | 2번째 필드 |
| `title` | string | 사람이 읽기 위한 제목 (`_` → 공백) | 필수 | 2번째 필드에서 생성 |
| `views` | integer (≥ 1) | 조회수 | 필수 | 3번째 필드 |
| `source_file` | string | 원본 파일 이름. 추적·재처리용 | 필수 | 수집기가 추가 |
| `ingested_at` | string (ISO 8601, UTC, 밀리초) | 수집기가 파일 처리를 시작한 시각. 같은 파일의 줄은 모두 같은 값 | 필수 | 수집기가 추가 |

- null 허용 필드 없음. 모든 필드가 항상 값이 있음

---

## 6. 발생과 식별

### 발생 주기와 양 (2026-12-14 실제 수집 2개 파일)

| 항목 | 01시 구간 (KST 10~11시) | 02시 구간 (KST 11~12시) |
|---|---|---|
| 원본 파일 | `pageviews-20261214-020000.gz` | `pageviews-20261214-030000.gz` |
| 원본 크기 (gzip) | 33.9 MB | 33.7 MB |
| 원본 전체 줄 수 (전 세계 위키) | 4,067,320 | 4,036,956 |
| **저장 줄 수 (ko + ko.m)** | **36,312** | **37,771** |
| 조회수 합계 | 64,045 | 67,306 |
| 저장 파일 크기 (gzip) | 0.53 MB | 0.56 MB |
| 처리 시간 (PC) | 9.1초 | 9.2초 |

- **발생 주기**: 1시간에 파일 1개
- **공개 지연**: 파일 이름 시각보다 최소 2.5시간 늦게 올라옴
    - `030000` 파일: 05:37 UTC 공개 (2시간 37분 지연)
    - `040000` 파일: 07:06 UTC까지 미공개 (3시간 6분 이상 지연)
    - 지연 시간은 파일마다 다름. 정확한 범위는 **미확인**
- **하루 양 (추정)**: 약 89만 줄, 저장 크기 약 12MB (오전 2시간 × 12). 시간대별 차이는 **미확인**
- **레코드 1건 평균 크기**: 압축 전 249바이트

### 분포 (02시 구간, 37,771줄)

| 항목 | 값 |
|---|---|
| 서로 다른 문서 수 | 34,099 |
| 데스크톱(`ko`) 조회수 | 25,519 (37.9%) |
| 모바일(`ko.m`) 조회수 | 41,787 (62.1%) |
| 조회수 1인 줄 | 28,880 (76.5%) |

- **조회수 대부분이 소수 문서에 몰림.** 4줄 중 3줄은 1시간에 1번만 조회된 문서
- **모바일이 데스크톱보다 많음.** 같은 문서도 `ko`·`ko.m` 두 줄로 나뉘므로 문서별 조회수는 두 줄을 합산해야 함
- 한 줄에 조회수 0인 경우 없음 → 1시간 동안 1번이라도 조회된 문서만 파일에 나옴

### 같은 기록을 구분하는 필드

| 단위 | 키 | 역할 |
|---|---|---|
| 줄 | `hour_start` + `domain_code` + `page_key` | **고유 키.** 02시 구간 파일에서 중복 0건 확인 |
| 파일 | `hour_start` (= `source_file`) | 같은 시간 파일은 다시 받지 않음 → 여러 번 실행해도 중복 없음 |

- 같은 파일은 PC와 클라우드 두 환경에서 처리해도 저장 줄 수·조회수 합계가 똑같았음 → 같은 입력이면 같은 결과

---

## 7. 품질 규칙

### 줄 단위 (수집기 `parse_line()`)

| 대상 | 규칙 | 어기면 |
|---|---|---|
| 도메인 코드 | `ko ` 또는 `ko.m `로 시작 | 대상 아님 → 건너뜀 (실패 아님) |
| 인코딩 | UTF-8로 읽을 수 있어야 함 | 저장 안 함. `data/rejected/pageviews/`에 사유와 원문 앞 500자 기록, `rejected` +1 |
| 필드 수 | 공백으로 나눴을 때 4개 | 위와 같음 (사유: `field count`) |
| 문서 제목 | 비어 있으면 안 됨 | 위와 같음 (사유: `empty title`) |
| 조회수 | 정수이고 1 이상 | 위와 같음 (사유: `invalid views`, `views < 1`) |

### 파일 단위 (수집기 `fetch_hour()`)

| 상황 | 처리 |
|---|---|
| 파일 없음 (HTTP 404) | 아직 공개 안 된 것으로 보고 그 회차 정상 종료. 다음 회차에 다시 시도 (실패 아님) |
| 내려받다 끊김, gzip 손상 | 최대 3번 재시도. 끝내 실패하면 `files_failed` +1, 그 시간부터 다음 회차에 다시 시도 |
| 중간 실패 | 임시 파일(`.part`)만 지움 → 반쪽 파일 안 남음 |

- **실제 실행 결과**: 2개 파일 74,083줄에서 규칙 위반 0건, 파일 실패 0개
- 규칙 위반 처리·재시도·반쪽 파일 방지는 합성 데이터 테스트로 확인함

### 아직 처리하지 않은 점

| 항목 | 내용 |
|---|---|
| 퍼센트 인코딩 제목 | `%_아라비카`처럼 `%`가 들어간 제목이 02시 구간에 1줄 있었음. 디코딩하지 않고 그대로 저장함. 편집 데이터와 합칠 때 맞지 않을 수 있음 |
| 파일 무결성 | 공식 체크섬 파일과 대조하지 않음. gzip 압축 해제 성공 여부로만 판단 |
| 빠진 시간 감지 | 404가 계속되면 그 시간 이후로 진행 안 함. 영구 누락된 시간이 있는지는 **미확인** |

---

## 8. 변환 흐름

```
dumps.wikimedia.org (1시간 gzip 파일, 전 세계 약 400만 줄)
   │  내려받으면서 바로 압축 해제 (원본 파일은 디스크에 저장 안 함)
   │
   ├─ ① ko·ko.m 아님 → 건너뜀
   ├─ ② 줄 규칙 위반 ─────────→ data/rejected/pageviews/date=YYYY-MM-DD/hour=HH.jsonl
   └─ ③ 변환 ─────────────────→ data/raw/pageviews/date=YYYY-MM-DD/hour=HH.jsonl.gz
                                  (HH = hour_start, 파일 이름 시각 − 1시간)
```

### ③ 변환 내용

| 원본 | 저장 | 변환 |
|---|---|---|
| 파일 이름 시각 (구간 끝) | `hour_start` | 1시간 빼서 구간 시작 시각으로 바꿈 |
| 1번째 필드 | `domain_code`, `access` | `access`는 `ko` → `desktop`, `ko.m` → `mobile-web`으로 새로 만듦 |
| 2번째 필드 | `page_key`, `title` | `page_key`는 그대로, `title`은 `_`를 공백으로 바꿔 새로 만듦 |
| 3번째 필드 | `views` | 문자열 → 정수 |
| 4번째 필드 | (버림) | 항상 0 |
| (없음) | `source_file`, `ingested_at` | 수집기가 추가 |

### 저장 형식

- **gzip 압축 JSON Lines**: 한 줄에 레코드 1건, UTF-8
    - 압축 이유: 1시간 약 9MB → 약 0.55MB
    - 내용 보기: `zcat data/raw/pageviews/date=2026-12-14/hour=02.jsonl.gz | head -n 3`
- **파티션**: `hour_start`(UTC) 기준 → 편집 데이터와 같은 `hour=HH`가 같은 1시간 구간
    - 예: 04:44 UTC 편집 이벤트(`raw/edits/.../hour=04`) ↔ 04:00~05:00 조회수(`raw/pageviews/.../hour=04`)
- 편집 데이터와 합칠 때는 언어(`wiki` ↔ `domain_code`, 예: `kowiki` ↔ `ko`·`ko.m`) + `page_key` + 시간 구간으로 연결

---

### DB 적재 (`pageviews_hourly`, 2026-12-22 추가)

- 코드: `loader/load_pageviews.py`, Airflow DAG `wiki_pageviews_daily`, 테이블 정의 `db/init/002_pageviews.sql`
- 변환: 원본 줄(도메인 × 문서) → 문서별로 데스크톱(`ko`)·모바일 웹(`ko.m`) 조회수를 합쳐 1행
- 적재 기준: 합계 조회수 **2 이상**인 문서만 (`--min-views`, 기본 2). 행이 없으면 그 시간 조회수 0 또는 1
    - 2026-12-15 실측: 문서 × 1시간 797,880개 중 조회수 1 이 76% → 전부 넣으면 하루 약 270MB(인덱스 포함), 기준 적용 시 192,847행·약 34MB
    - 걸러진 조회수(하루 약 42%)는 대부분 많은 문서에 1회씩 흩어진 값이라 급상승 판단에 영향 작음
    - 걸러진 문서 수·조회수는 `pageviews_load_log` 에 시간마다 남김 → 원본 합계와 대조 가능, 기준을 바꾸면 원본 파일로 다시 적재

| 컬럼 | 타입 | 설명 |
|---|---|---|
| hour_start | timestamptz | 1시간 구간 시작 (UTC) = 파일 시각 − 1시간. 편집 집계와 같은 기준 |
| wiki | text | `kowiki` |
| page_key | text | 제목 공백 → `_` (편집 데이터 page_key 와 같은 형식) |
| views_desktop / views_mobile | integer | `ko` / `ko.m` 조회수 |
| views | integer | 합계 |

- 키: `PRIMARY KEY (hour_start, wiki, page_key)`, 문서별 시간 흐름 조회용 인덱스 `(wiki, page_key, hour_start)`
- 다시 적재: 시간 단위로 삭제 후 다시 넣음 (한 트랜잭션) → 같은 날짜를 여러 번 적재해도 행 수 그대로
- 적재 기록 `pageviews_load_log`: 시간마다 원본 줄 수, 전체 문서 수·조회수, 적재 문서 수·조회수, 적재 기준

# 공통

## 9. 출처 · 보안 · 보관

### 출처와 이용 조건

| 항목 | 편집 이벤트 (raw_edits) | 시간별 조회수 (raw_pageviews) |
|---|---|---|
| 출처 | Wikimedia EventStreams `recentchange` — https://stream.wikimedia.org/v2/stream/recentchange | Wikimedia Analytics Pageviews — https://dumps.wikimedia.org/other/pageviews/ |
| 공식 문서 | https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service | https://dumps.wikimedia.org/other/pageviews/readme.html |
| 제공 방식 | 실시간 스트림 (SSE) | 1시간 단위 gzip 파일 |
| 비용·인증 | 무료, API 키 불필요 | 무료, API 키 불필요 |
| 라이선스 | **미확인.** 위키백과 본문은 CC BY-SA 4.0이지만 편집 이벤트 메타데이터에 적용되는 조건은 확인 못 함 | **CC0** (공식 readme: "All Analytics datasets are available under the Creative Commons CC0 dedication", 2026-12-14 확인) |
| 접속 조건 | 도구를 식별할 수 있는 User-Agent 필요 (Wikimedia User-Agent 정책). 수집기는 `wiki-radar-study/0.1` 사용 | 같음. 파일은 동시에 여러 개 받지 않고 순서대로 1개씩 받음 |

- 외부 공개·재배포 전에는 Wikimedia 이용 약관 확인 필요 (특히 편집 이벤트)
- 라이선스 최종 판단은 확정하지 않음

### 개인정보와 민감한 값

| 데이터 | 필드 | 내용 | 처리 |
|---|---|---|---|
| 편집 이벤트 | `user` | 편집자 계정 이름. 로그인 안 한 편집자는 IP 주소일 수 있음 | **원문 저장 안 함.** 비밀 키를 섞은 해시(`user_hash`)만 저장 |
| 편집 이벤트 | `comment`, `parsedcomment` | 편집자가 자유롭게 쓰는 편집 요약 | 저장 안 함 |
| 편집 이벤트 | `data/landing/edits/` | `--keep-raw` 사용 시 원본 그대로 저장 → `user`·`comment` 원문 포함 | git 제외, 짧게 보관 (아래 참고) |
| 공통 | `.state/hash_key` | 해시 비밀 키. 유출되면 공개된 사용자 이름 목록과 대조해 해시를 되돌릴 수 있음 | git 제외 (`.gitignore`) |
| 조회수 | (해당 없음) | 문서별 조회수 합계만 있음. 누가 조회했는지 정보 없음 | 개인정보 없음 |

- 편집자 정보는 위키백과에 이미 공개된 정보임. 그래도 이 프로젝트는 편집자가 아니라 문서를 분석하므로 원문을 둘 필요 없음
- 문서 제목에는 실존 인물 이름이 들어갈 수 있음 (공개된 위키백과 문서 제목). 분석 결과를 외부에 공유할 때는 특정 인물을 부각하지 않도록 주의
- 비로그인 편집자를 IP 대신 임시 계정 이름으로 표시하는지는 kowiki 기준 **미확인**

### 보관 기간 (프로젝트 기준안, 자동 삭제는 미구현)

| 위치 | 보관 기간 (안) | 하루 크기 (추정) | 이유 |
|---|---|---|---|
| `data/landing/edits/` | 7일 | 약 20MB 이하 | 개인정보 원문 포함. 변환 결과 검증 용도로만 사용 |
| `data/raw/edits/` | 90일 | 약 8MB | 급상승 탐지는 최근 데이터 위주. DB 적재 후에는 재처리용 백업 |
| `data/raw/pageviews/` | 90일 | 약 12MB | 위와 같음. 원본 파일은 위키미디어에서 다시 받을 수 있음 |
| `data/rejected/` | 30일 | 지금까지 0건 | 품질 규칙 점검 용도 |
| DB `pageviews_hourly` | 90일 (안) | 약 34MB (2026-12-15 실측, 인덱스 포함) | 90일 약 3GB. 삭제는 시간 범위 DELETE 후 VACUUM (미구현) |
| `logs/` | 30일 | 작음 | 실행 기록 확인 용도 |

- 90일 보관 시 raw 합계 약 1.8GB (추정)
- **다시 받을 수 있는 기간이 데이터마다 다름**
    - 조회수: 2015년 5월 이후 파일을 공식 사이트에서 계속 제공함 (readme) → 로컬 데이터를 지워도 다시 받을 수 있음
    - 편집 이벤트: 스트림 서버가 과거 이벤트를 보관하는 기간 **미확인** → 그 기간보다 길게 수집을 멈추면 되찾을 수 없음. 로컬 raw가 유일한 사본
- 자동 삭제 미구현. 지금은 수동으로 지움
- `data/landing/edits/` 하루 크기는 원본 1건 약 1KB × 하루 약 18,600건으로 추정한 값
