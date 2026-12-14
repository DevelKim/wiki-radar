# 조회수 수집기 (collect_pageviews.py)

- 위키미디어가 1시간마다 공개하는 조회수 파일(pageviews)을 받아 **한국어 위키백과(ko, ko.m)** 줄만 저장함
- 문서 버전: v1.0
- 작성일: 2026-12-14

## 실행 환경

| 항목 | 내용 |
|---|---|
| Python | 3.10 이상 (검증: 3.13) |
| 외부 라이브러리 | 없음 (표준 라이브러리만 사용) |
| 네트워크 | `https://dumps.wikimedia.org` 접속 가능해야 함 (API 키 불필요) |
| 디스크 | 파일 1개당 약 34MB를 내려받지만 디스크에는 저장 안 함 (받으면서 바로 압축 해제·필터링) |

## 실행 명령

- 저장소 최상위 폴더에서 실행
- Git Bash에서는 경로에 `/` 사용

```bash
# 밀린 시간 받고 종료 (처음 실행이면 최근 6시간부터 시도)
python collector/collect_pageviews.py

# 30분마다 반복 실행 (Ctrl+C로 종료)
python collector/collect_pageviews.py --every 30

# 기간 지정 (hour_start 기준, --end 미포함). 체크포인트는 무시·갱신 안 함
python collector/collect_pageviews.py --start 2026-12-14T00 --end 2026-12-14T03
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--every` | 0 (한 번만) | 반복 간격(분) |
| `--start` / `--end` | 없음 | 받을 기간 (UTC hour_start, `--end` 미포함) |
| `--backfill-hours` | 6 | 처음 실행 시 몇 시간 전부터 시도할지 |
| `--max-files` | 24 | 한 회차에 받을 최대 파일 수 |
| `--retries` | 3 | 파일당 재시도 횟수 |
| `--force` | 끔 | 이미 저장된 시간도 다시 받음 |
| `--out-dir` / `--state-dir` / `--log-file` | data / .state / logs/collect_pageviews.log | 저장 위치 |

## 파일 이름과 시간 구간

- 파일 이름 시각 = **집계 구간의 끝 시각 (UTC)**
- 저장은 **구간 시작 시각(hour_start)** 기준 → 편집 데이터의 `hour=HH` 파티션과 같은 구간끼리 맞춰짐

| 원본 파일 | 집계 구간 (UTC) | 집계 구간 (KST) | 저장 위치 |
|---|---|---|---|
| `pageviews-20261214-030000.gz` | 02:00 ~ 03:00 | 11:00 ~ 12:00 | `date=2026-12-14/hour=02.jsonl.gz` |

## 저장 위치

| 경로 | 내용 | git |
|---|---|---|
| `data/raw/pageviews/date=YYYY-MM-DD/hour=HH.jsonl.gz` | 저장된 조회수 (gzip 압축 JSON Lines) | 제외 |
| `data/rejected/pageviews/date=YYYY-MM-DD/hour=HH.jsonl` | 규칙 위반 줄과 사유 (위반이 있을 때만 생성) | 제외 |
| `.state/pageviews_checkpoint.json` | 마지막으로 저장 완료한 hour_start | 제외 |
| `logs/collect_pageviews.log` | 실행 로그 | 제외 |
| `samples/pageviews_sample.jsonl` | 실제 수집 데이터 샘플 3건 | 포함 |
| `samples/collect_pageviews_run.log` | 실제 실행 로그 | 포함 |

- 압축해서 저장하는 이유: 1시간에 약 3.7만 줄 → 압축 안 하면 약 9MB, 압축하면 약 0.54MB
- 내용 보기: `zcat data/raw/pageviews/date=2026-12-14/hour=02.jsonl.gz | head -n 3`

## 실행 로그 (2026-12-14, 실제 파일)

```text
2026-12-14 07:00:22 INFO 수집 시작 base_url=https://dumps.wikimedia.org/other/pageviews every=-분 resume_from=없음
2026-12-14 07:00:22 INFO 회차 시작 대상 2026-12-14T01:00:00Z ~ 2026-12-14T06:00:00Z (6개)
2026-12-14 07:00:29 INFO 파일 완료 hour_start=2026-12-14T01:00:00Z file=pageviews-20261214-020000.gz lines=4067320 saved=36312 rejected=0 views=64045 size=33.9MB elapsed=7.3s
2026-12-14 07:00:36 INFO 파일 완료 hour_start=2026-12-14T02:00:00Z file=pageviews-20261214-030000.gz lines=4036956 saved=37771 rejected=0 views=67306 size=33.7MB elapsed=6.9s
2026-12-14 07:00:37 INFO 아직 공개 안 됨 pageviews-20261214-040000.gz → 이번 회차 종료
2026-12-14 07:00:37 INFO 수집 종료 files_ok=2 files_skipped=0 files_failed=0 not_published=1 saved=74083 rejected=0 elapsed=14.5s
2026-12-14 07:00:37 INFO 수집 시작 base_url=https://dumps.wikimedia.org/other/pageviews every=-분 resume_from=있음
2026-12-14 07:00:37 INFO 회차 시작 대상 2026-12-14T03:00:00Z ~ 2026-12-14T06:00:00Z (4개)
2026-12-14 07:00:37 INFO 아직 공개 안 됨 pageviews-20261214-040000.gz → 이번 회차 종료
2026-12-14 07:00:37 INFO 수집 종료 files_ok=0 files_skipped=0 files_failed=0 not_published=1 saved=0 rejected=0 elapsed=0.2s
```

| 항목 | 값 |
|---|---|
| 저장 파일 | 2개 (KST 2026-12-14 10:00 ~ 12:00) |
| **저장 건수** | **74,083줄** (36,312 + 37,771) |
| **실패** | **파일 0개, 줄 0건** |
| **소요 시간** | **14.5초** (파일 1개당 약 7초) |
| 아직 공개 안 된 파일 | 1개 (정상 종료 사유, 실패 아님) |

- 로그 항목: `lines` 파일 전체 줄 수(전 세계 위키), `saved` 저장한 ko·ko.m 줄 수, `rejected` 규칙 위반 줄 수, `views` 저장한 조회수 합계, `size` 내려받은 gzip 크기
- 두 번째 실행: 체크포인트(02시) 다음인 03시부터 시도함 → 이어 받기 확인

## 이어 받기와 반복 실행

- 파일 1개를 끝까지 저장한 뒤에만 체크포인트 갱신
- 다시 실행하면 체크포인트 다음 시간부터 현재까지 순서대로 받음
- 아직 공개 안 된 파일(404)을 만나면 그 회차는 정상 종료 → 다음 회차에 다시 시도
- 내려받다 끊기면 최대 3번 재시도. 끝내 실패하면 그 회차 종료, 다음 회차에 그 시간부터 다시 시도
- 임시 파일(`.part`)에 쓰고 성공했을 때만 이름을 바꿈 → 중간에 꺼져도 반쪽 파일 안 남음
- 이미 저장된 시간은 건너뜀 → 같은 기간을 여러 번 실행해도 결과 같음
- 공개 지연: 파일 이름 시각보다 약 2.5시간 이상 늦게 올라옴 (2026-12-14 관찰). 30~60분 간격 반복이면 충분함

## 테스트

- 네트워크 없이 모의 HTTP 서버로 합성 gzip 파일을 내려보내 검증

```bash
python -m unittest discover -s tests -v
```

| 테스트 | 확인 내용 |
|---|---|
| `test_file_name_is_end_of_hour` | hour_start → 파일 이름(끝 시각) 변환, 연말에 연·월 폴더가 넘어가는 경우 |
| `test_filter_partition_and_reject` | ko·ko.m만 저장, hour_start 파티션, 필드 수·조회수 규칙 위반 줄은 rejected |
| `test_stop_at_not_published_and_resume` | 404에서 멈추고 체크포인트 저장, 다시 실행하면 다음 시간부터 시도 |
| `test_skip_existing` | 이미 저장된 시간은 다시 받지 않음, `--force` 시에만 다시 받음 |
| `test_truncated_download_leaves_no_partial_file` | 내려받다 끊기면 재시도, 끝내 실패해도 반쪽 파일 없음 |
| `test_plan_first_run_uses_backfill` | 처음 실행 시 대상 시간 계산, 진행 중인 시간 제외 |
