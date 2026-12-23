# 실행 기록: Airflow 날짜별 실행 (wiki_edits_daily)

- 구성·실행 방법: [README 의 "Airflow 날짜별 실행"](../README.md#64-airflow-날짜별-실행-wiki_edits_daily)
- 이 문서는 실제로 돌려 본 결과와 건수 표만 모음
- 날짜는 모두 UTC 기준 (logical date `2026-12-15T00:00:00+00:00` → event_time 2026-12-15 00:00 ~ 24:00 UTC)

## 1. 확인 항목과 방법

| 확인 항목 | 방법 | 통과 기준 |
|---|---|---|
| 날짜가 코드가 아닌 실행 날짜에서 옴 | task 로그의 `logical_date=… → 처리 날짜(UTC)=…` 줄, Spark 명령의 `--start-date`·`--end-date` | 실행마다 지정한 날짜가 그대로 넘어감 |
| Airflow 결과와 실제 건수 일치 | `check_counts` task 가 Spark 건수와 DB 원본 건수(`count_source`)를 대조 | 성공 = 입력·중복 제거 후 건수가 DB 와 같음 |
| 한 날짜 다시 실행 | Clear 전후 `python tools/curated_status.py` 비교 | 그 날짜만 파일 ID·쓴 시각이 바뀌고 건수는 같음, 다른 날짜는 파일 ID 그대로 |
| 데이터 없는 날짜 | 수집 전 날짜(2026-12-10) 실행 | `spark_edits_hourly` 실패, 로그에 "입력 0건", 결과 폴더 안 생김 |

## 2. 테스트 DB 실행 (2026-12-22)

- 목적: PC 실행 전에 DAG 흐름 확인
- 데이터: 통합 테스트용 소규모 DB. 2026-12-16 의 27행(고유 22, 다시 보낸 5)을 복사해 2026-12-15 를 만들어 날짜 2개 준비
- 환경: Airflow 3.4.1 (`airflow standalone`, LocalExecutor, 메타데이터 DB PostgreSQL 16), PySpark 4.2.1

### 날짜별 실행 결과

| 실행 (run_id) | 처리 날짜 (UTC) | DAG 결과 | count_source | spark_edits_hourly | check_counts | 입력 | 중복 제거 후 | 집계 행 | DB 원본 (전체 / 고유) |
|---|---|---|---|---|---|---|---|---|---|
| manual__2026-12-15 | 2026-12-15 | success | success | success | success | 27 | 22 | 14 | 27 / 22 |
| manual__2026-12-16 | 2026-12-16 | success | success | success | success | 27 | 22 | 14 | 27 / 22 |
| manual__2026-12-10 | 2026-12-10 | **failed** | success | **failed** | upstream_failed | 0 | - | - | 0 / 0 |

### 한 날짜 다시 실행 (2026-12-15 Clear)

| 시점 | 날짜 | 입력 | 중복 제거 후 | 집계 행 | Parquet 파일 ID | 파일 쓴 시각 (UTC) |
|---|---|---|---|---|---|---|
| Clear 전 | 2026-12-15 | 27 | 22 | 14 | d317cac7 | 07:08:12 |
| Clear 전 | 2026-12-16 | 27 | 22 | 14 | 0e659a95 | 07:08:41 |
| Clear 후 | 2026-12-15 | 27 | 22 | 14 | **5e06bac7** | **07:09:48** |
| Clear 후 | 2026-12-16 | 27 | 22 | 14 | 0e659a95 | 07:08:41 |

- 2026-12-15: 파일을 새로 썼고(ID·시각 바뀜) 건수는 같음 → 다시 실행해도 결과가 같음
- 2026-12-16: 파일 ID·시각 그대로 → 다른 날짜 결과는 건드리지 않음 (날짜 폴더 단위 덮어쓰기)
- Clear 한 실행은 task 로그가 `attempt=2` 로 따로 남아 처음 실행 기록과 구분됨

### 데이터 없는 날짜 (2026-12-10)

- `spark_edits_hourly` 로그 (발췌)

```
INFO edits_hourly: 처리 시작: source=postgres 범위(UTC)=2026-12-10 ~ 2026-12-10
ERROR edits_hourly: 입력 0건: postgres 의 event_time(UTC) 2026-12-10 ~ 2026-12-10 범위에 이벤트 없음. 확인할 것: 수집기·Consumer 가 그 시간대에 돌았는지, 날짜(UTC 기준)를 잘못 넘기지 않았는지
Task failed with exception: AirflowFailException: 2026-12-10 (UTC) 입력 0건 → 실패 처리. 그 날짜 결과 폴더는 만들거나 바꾸지 않음 (DB edits_received 해당 날짜 0건)
```

- 재시도 없이 1회 시도(`attempt=1`)로 바로 실패 → 재시도해도 결과가 같은 오류라 기다리지 않음
- `data/curated/edits_hourly/` 에 `event_date=2026-12-10` 폴더 안 생김
- 단위 테스트: `tests/test_airflow_dag.py` (날짜 변환·Spark 명령·건수 점검 9종·DAG 구조, 12개 통과)

## 3. PC 첫 실행 실패와 조치 (2026-12-22)

| 단계 | 내용 |
|---|---|
| 현상 | 12-15·12-16 실행에서 `count_source` 성공, `spark_edits_hourly` 가 재시도 2회 후 실패. 로그: `Mkdirs failed to create file:/opt/wiki-radar/data/curated/edits_hourly/.spark-staging-…` |
| 원인 가설 | 결과 폴더를 다른 사용자가 만들어 Airflow 사용자가 쓸 수 없음 |
| 확인 | 컨테이너 안에서 `id` → `uid=50000(airflow)`. `data/curated`, `edits_hourly` 모두 `root root drwxr-xr-x` (Spark 직접 실행 때 spark 컨테이너가 root 로 만든 폴더). airflow 사용자로 `mkdir` → `Permission denied` |
| 조치 | 기존 폴더 소유자를 uid 50000 으로 변경 (`chown -R 50000:0 data/curated logs`), spark 컨테이너도 uid 50000 으로 실행하도록 이미지 변경 |
| 재발 방지 | 같은 폴더에 쓰는 두 컨테이너(spark, airflow)의 실행 사용자를 uid 50000 으로 통일. 컨테이너 테스트 환경은 root 로 실행해 이 문제가 드러나지 않았음 → PC 실행 결과로 확인 |

- 12-10(데이터 없는 날짜)은 이 문제와 상관없이 입력 0건으로 실패 (의도한 결과)

## 4. PC 실행 (2026-12-22, Windows PC + Docker Compose)

- 환경: `docker compose --profile airflow up -d airflow` (Airflow 3.4.1 standalone, PySpark 4.2.1), 권한 조치(3절) 후 실행
- 실행: `airflow dags trigger wiki_edits_daily --logical-date <날짜>T00:00:00+00:00` 로 날짜 4개 수동 실행 (12-15·12-16 은 권한 조치 후 Clear 로 다시 실행)

### 날짜별 실행 결과

| 실행 (run_id) | 처리 날짜 (UTC) | DAG 결과 | 입력 (`edits_received`) | 중복 제거 후 | 걸러진 중복 | 집계 행 | DB 집계와 불일치 |
|---|---|---|---|---|---|---|---|
| manual__2026-12-14 | 2026-12-14 | success | 13,359 | 8,205 | 5,154 | 2,351 | 0 |
| manual__2026-12-15 | 2026-12-15 | success | 9,300 | 9,300 | 0 | 2,392 | 0 |
| manual__2026-12-16 | 2026-12-16 | success | 7,557 | 7,557 | 0 | 2,471 | 0 |
| manual__2026-12-10 | 2026-12-10 | **failed** | 0 | - | - | - | - |

- 성공한 실행은 모두 `check_counts` 통과 → Spark 의 입력·중복 제거 후 건수가 DB 원본(`edits_received` 전체, `edits` 고유)과 같음
- 다시 보낸 5,154건은 모두 이벤트 시각이 12-14(UTC) → 12-14 만 입력 > 중복 제거 후, 12-15·12-16 은 중복 없음
- 전체 실행(Spark 직접 실행, 입력 31,400 / 중복 제거 후 26,246)과 대조
    - 날짜 3개 합: 입력 30,216 / 중복 제거 후 25,062 → 차이 1,184건 = 이번에 실행하지 않은 12-17 의 건수
    - 걸러진 중복 합 5,154 = 전체 실행과 같음
- Airflow 화면 (최근 24시간): DAG 실행 성공 3·실패 1, task 성공 10·실패 1·upstream 실패 1
    - task 수: 성공 3개 실행 × 3 + 12-10 의 count_source 1 = 성공 10, 12-10 의 spark_edits_hourly 실패 1, check_counts upstream 실패 1

### 한 날짜 다시 실행 (2026-12-15 Clear)

| 시점 | 날짜 | 입력 | 중복 제거 후 | 집계 행 | Parquet 파일 ID | 파일 쓴 시각 (UTC) |
|---|---|---|---|---|---|---|
| Clear 전 | 2026-12-14 | 13,359 | 8,205 | 2,351 | 6f42dde0 | 07:52:02 |
| Clear 전 | 2026-12-15 | 9,300 | 9,300 | 2,392 | ac1b2825 | 07:50:05 |
| Clear 전 | 2026-12-16 | 7,557 | 7,557 | 2,471 | fd3a1f10 | 07:51:02 |
| Clear 전 | 2026-12-17 | - | - | - | e6114b1c | 04:41:50 |
| Clear 후 | 2026-12-14 | 13,359 | 8,205 | 2,351 | 6f42dde0 | 07:52:02 |
| Clear 후 | 2026-12-15 | 9,300 | 9,300 | 2,392 | **9a11174f** | **07:54:50** |
| Clear 후 | 2026-12-16 | 7,557 | 7,557 | 2,471 | fd3a1f10 | 07:51:02 |
| Clear 후 | 2026-12-17 | - | - | - | e6114b1c | 04:41:50 |

- 12-15: 파일을 새로 씀(ID·시각 바뀜), 입력·중복 제거 후·집계 행 그대로 → 다시 실행해도 결과 같음
- 12-14·12-16: Airflow 로 처리한 다른 날짜, 파일 ID·시각 그대로
- 12-17: Airflow 로 처리하지 않은 날짜. 4차시 Spark 직접 실행 결과(04:41)가 그대로 남음 → 날짜 단위 덮어쓰기가 다른 날짜 폴더를 지우지 않음

### 데이터 없는 날짜 (2026-12-10)

- `spark_edits_hourly` 실패, `check_counts` upstream_failed, DAG 실행 failed (빨간색)
- 로그

```
입력 0건: postgres 의 event_time(UTC) 2026-12-10 ~ 2026-12-10 범위에 이벤트 없음. 확인할 것: 수집기·Consumer 가 그 시간대에 돌았는지, 날짜(UTC 기준)를 잘못 넘기지 않았는지
2026-12-10 (UTC) 입력 0건 → 실패 처리. 그 날짜 결과 폴더는 만들거나 바꾸지 않음 (DB edits_received 해당 날짜 0건)
```

- `data/curated/edits_hourly/` 에 `event_date=2026-12-10` 폴더 없음 (위 표에 날짜 없음)
