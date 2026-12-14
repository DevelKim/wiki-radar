# 편집 스트림 수집기 (collect_edits.py)

위키백과 편집 스트림(EventStreams `recentchange`)을 실시간으로 받음. 그중 **한국어 위키백과(kowiki)** 이벤트만 로컬 파일(JSON Lines)로 저장함.

- 문서 버전: v1.0
- 작성일: 2026-12-11

## 실행 환경

| 항목 | 내용 |
|---|---|
| Python | 3.10 이상 (검증: 3.13) |
| 외부 라이브러리 | 없음 (표준 라이브러리만 사용) |
| 네트워크 | `https://stream.wikimedia.org` 접속 가능해야 함 (API 키 불필요) |
| OS | Linux에서 검증. Windows·macOS도 같은 명령으로 실행 가능. Windows는 `python3` 대신 `python` 사용. Git Bash에서는 경로에 `/` 사용 (`\`는 이스케이프 문자로 처리됨). cmd·PowerShell에서는 `\`, `/` 모두 가능 |

## 실행 명령

저장소 최상위 폴더에서 실행함.

```bash
# 5분 수집 후 종료
python collector/collect_edits.py --duration 300

# 계속 수집 (Ctrl+C로 종료하면 저장·체크포인트 후 끝남)
python collector/collect_edits.py

# 100건 저장하면 종료
python collector/collect_edits.py --max-events 100

# 체크포인트를 무시하고 현재 시점부터 새로 받기
python collector/collect_edits.py --duration 300 --no-resume

# 변환 전 원본도 함께 보관 (data/landing/)
python collector/collect_edits.py --duration 60 --keep-raw
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--duration` | 0 (계속) | 실행 시간(초) |
| `--max-events` | 0 (제한 없음) | 저장 건수 상한 |
| `--wiki` | kowiki | 저장할 위키 |
| `--out-dir` | data | 데이터 저장 폴더 |
| `--state-dir` | .state | 체크포인트·해시 키 폴더 |
| `--log-file` | logs/collect_edits.log | 로그 파일 |
| `--flush-sec` | 5 | 디스크 반영·체크포인트 저장 주기(초) |
| `--report-sec` | 60 | 진행 로그 주기(초) |
| `--keep-raw` | 끔 | 변환 전 원본 문자열을 `data/landing/`에 그대로 보관 |

## 저장 위치

| 경로 | 내용 | git |
|---|---|---|
| `data/raw/edits/date=YYYY-MM-DD/hour=HH.jsonl` | 저장된 편집 이벤트 (**UTC 기준** 날짜/시간 파티션) | 제외 |
| `data/landing/edits/date=YYYY-MM-DD/hour=HH.jsonl` | `--keep-raw` 사용 시, 변환 전 원본 (kowiki만, **받은 시각** 기준 파티션). 편집자 이름·편집 요약 포함 | **제외 (개인정보)** |
| `data/rejected/edits/...` | 품질 규칙을 어긴 이벤트와 사유 | 제외 |
| `.state/edits_checkpoint.json` | 마지막 이벤트 ID (이어 받기용) | 제외 |
| `.state/hash_key` | 편집자 이름 해시용 비밀 키 | **제외 (올리지 말 것)** |
| `logs/collect_edits.log` | 실행 로그 | 제외 |
| `samples/edits_sample.jsonl` | 실제 수집 데이터 샘플 3건 | 포함 |
| `samples/collect_edits_run.log` | 실제 실행 로그 | 포함 |

## 실행 로그 (2026-12-11, 실제 스트림)

1차 실행은 2분 동안 수집함. 2차 실행은 종료 후 다시 실행해서 체크포인트부터 이어 받았고, 1분 동안 수집함.

```text
2026-12-11 05:25:05 INFO 수집 시작 url=https://stream.wikimedia.org/v2/stream/recentchange wiki=kowiki duration=120.0 max_events=0 resume_from=없음(현재 시점부터)
2026-12-11 05:25:35 INFO 진행 received=1658 saved=1 failed=0 skipped=1657 reconnects=0 elapsed=30.0s saved_per_min=2.0
2026-12-11 05:26:05 INFO 진행 received=3427 saved=2 failed=0 skipped=3425 reconnects=0 elapsed=60.0s saved_per_min=2.0
2026-12-11 05:26:35 INFO 진행 received=5268 saved=3 failed=0 skipped=5265 reconnects=0 elapsed=90.0s saved_per_min=2.0
2026-12-11 05:27:05 INFO 수집 종료 received=6749 saved=9 failed=0 skipped=6740 reconnects=0 elapsed=120.1s saved_per_min=4.5
2026-12-11 05:27:11 INFO 수집 시작 url=https://stream.wikimedia.org/v2/stream/recentchange wiki=kowiki duration=60.0 max_events=0 resume_from=있음
2026-12-11 05:27:41 INFO 진행 received=2067 saved=0 failed=0 skipped=2067 reconnects=0 elapsed=30.0s saved_per_min=0.0
2026-12-11 05:28:11 INFO 수집 종료 received=3823 saved=14 failed=0 skipped=3809 reconnects=0 elapsed=60.0s saved_per_min=14.0
```

| 항목 | 1차 실행 | 2차 실행 (이어 받기) | 합계 |
|---|---|---|---|
| 받은 이벤트 (전 세계 위키) | 6,749 | 3,823 | 10,572 |
| **저장 (kowiki)** | **9** | **14** | **23** |
| **실패** | **0** | **0** | **0** |
| 건너뜀 (다른 위키) | 6,740 | 3,809 | 10,549 |
| **소요 시간** | **120.1초** | **60.0초** | 180.1초 |

- 두 번 실행한 결과를 합쳐도 `event_id` 중복은 0건이었음 (23건 모두 고유).
- 로그 항목의 의미: `received` 스트림에서 받은 전체, `saved` 저장 성공, `failed` JSON 파싱·품질 검증·파일 쓰기 실패, `skipped` 대상이 아닌 위키, `reconnects` 재연결 횟수.

## 이어 받기와 반복 실행

- 수집기는 5초마다 **데이터를 먼저 디스크에 쓰고**, 그다음 마지막 이벤트 ID를 체크포인트에 저장함.
- 다시 실행하면 `Last-Event-ID` 헤더로 그 다음 이벤트부터 받음. 꺼져 있던 동안의 이벤트도 받아 옴.
- 다만 스트림 서버가 과거 이벤트를 보관하는 기간에는 한도가 있음. 정확한 기간은 **미확인**임.
- 네트워크가 끊기면 1초, 2초, 4초… 간격을 늘려 가며(최대 60초) 자동으로 재연결함.
- 강제 종료처럼 체크포인트 저장 직전에 꺼지면, 마지막 몇 초 분량이 다음 실행에서 **중복 저장될 수 있음**(at-least-once). 이후 DB에 적재할 때 `event_id`로 중복을 제거함.

**실제 스트림 검증 (2026-12-14)**: 30초 수집 → **90초 정지** → 30초 재수집으로 확인함.

```text
2026-12-14 02:18:42 INFO 수집 시작 ... resume_from=없음(현재 시점부터)
2026-12-14 02:19:12 INFO 수집 종료 received=765 saved=5 failed=0 skipped=760 reconnects=0 elapsed=30.0s saved_per_min=10.0
2026-12-14 02:20:43 INFO 수집 시작 ... resume_from=있음
2026-12-14 02:21:13 INFO 수집 종료 received=3364 saved=9 failed=0 skipped=3355 reconnects=0 elapsed=30.0s saved_per_min=18.0
```

- 정지했던 90초(02:19:12~02:20:42 UTC) 사이에 발생한 kowiki 이벤트 **8건**이 재시작 직후(02:20:43)에 저장됨.
- 두 번째 실행은 같은 30초 동안 받은 이벤트가 4배 이상 많음(765 → 3,364). 밀린 구간을 먼저 따라잡았기 때문임.
- 합계 14건 중 `event_id` 중복은 0건이었음.

일정 간격으로 반복 실행하는 예시임. **cron·작업 스케줄러 등록 자체는 아직 실제로 실행해 보지 않음.** 이어 받기가 되므로 실행 사이의 공백에도 데이터가 빠지지 않음.

```bash
# Linux/macOS cron: 10분마다 9분씩 수집
*/10 * * * * cd /path/to/wiki-radar && python3 collector/collect_edits.py --duration 540
```

```powershell
# Windows 작업 스케줄러: 10분마다 반복하는 작업 등록
schtasks /Create /TN "wiki-radar-edits" /SC MINUTE /MO 10 `
  /TR "cmd /c cd /d C:\path\to\wiki-radar && python collector\collect_edits.py --duration 540"
```

## 수집 결과 요약 (tools/summarize_edits.py)

`data/raw/edits/`를 읽어서 명세서에 쓸 수치를 Markdown 표로 출력함. 출력 항목은 건수, 분당 빈도, 종류·namespace 분포, 봇 비율, null 패턴, 중복, 수집 지연, 크기임.

```bash
python tools/summarize_edits.py                               # data/ 전체
python tools/summarize_edits.py --data-dir data_1h            # 다른 폴더
python tools/summarize_edits.py --from 2026-12-14T11:00:00Z --to 2026-12-14T12:00:00Z
python tools/summarize_edits.py > docs/collect_summary.md     # 파일로 저장
```

- `--from`·`--to`는 `event_time`(UTC) 기준임. `--from`은 그 시각을 포함하고, `--to`는 포함하지 않음.
- 처음과 끝 1분은 일부만 수집됐을 수 있으므로 분당 최소·최대·중앙값 계산에서 뺌.
- `rejected` 건수와 파일 크기는 기간 필터와 관계없이 전체 기준임.

## 테스트

테스트는 네트워크 없이 모의 SSE 서버(`tests/mock_sse_server.py`)로 실행함. 합성 이벤트 8건을 재생함.

```bash
python -m unittest discover -s tests -v
```

| 테스트 | 확인 내용 |
|---|---|
| `test_filter_validate_and_partition` | kowiki만 저장, 깨진 JSON과 제목 없는 이벤트는 rejected로 분리, UTC 시간별 파일 분할, 편집자 원문 미저장 |
| `test_reconnect_after_disconnect` | 서버가 연결을 끊어도 재연결해 중복·누락 없이 수집 |
| `test_resume_after_restart` | 수집기를 껐다 켜면 체크포인트부터 이어 받음 |
| `test_keep_raw_saves_original_unchanged` | `--keep-raw` 원본이 변환 없이 바이트 단위로 동일하게 저장됨 |
| `test_no_landing_without_option` | 옵션이 없으면 원본 폴더를 만들지 않음 |
| `test_summarize_edits.py` (3개) | 요약 스크립트: 건수·기간·중복·null 패턴·rejected 사유, 기간 필터, 빈 폴더 |
| `test_hash_is_stable` | 같은 편집자는 항상 같은 해시값 |
