"""
편집 이벤트 Spark 배치: 중복 제거 → 문서별·1시간별 편집 집계 → Parquet

- 입력 (--source)
    - postgres (기본): edits_received 테이블 (Consumer 가 받은 메시지 전부, 다시 보낸 중복 포함)
        - edits 테이블은 이미 중복을 거른 결과라 입력으로 쓰지 않음 (검증용으로만 사용)
    - kafka: wiki.edits 토픽 전체 (처음부터 끝 offset 까지 배치로 읽음, 보존 기간이 지난 메시지는 없음)
- 스키마: 코드에 직접 지정 (RAW_SCHEMA, JDBC_SCHEMA) → Spark 추측 안 함
- 처리 순서
    1. 규칙 검사: 필수 필드·change_type 값·시각 형식 → 어긴 행은 rejected 로 따로 저장
    2. 중복 제거: event_id(원본 meta.id) 기준 1건만 남김. 남길 행은 (kafka_partition, kafka_offset) 가장 앞선 것
    3. 집계: 본문 문서(namespace 0)의 편집·새 문서만, (wiki, page_key, 1시간) 단위
        - 세는 값: 편집 수(전체·사람·봇), 사람 편집자 수, 새 문서 여부, 바이트 순변화·변화 총량, 첫·마지막 편집 시각
    4. 저장: Parquet, event_time(UTC) 기준 날짜 폴더 event_date=YYYY-MM-DD
        - 동적 덮어쓰기: 이번 입력에 있는 날짜 폴더만 통째로 바꿈 → 같은 입력으로 다시 돌려도 결과 같음
        - 수집 시각이 아니라 이벤트 시각으로 나눔 → 다시 보낸 이벤트도 같은 폴더·같은 키로 모여 중복 제거됨
- 시각은 모두 UTC (spark.sql.session.timeZone=UTC)
- 처리 날짜 범위: --start-date / --end-date (UTC 날짜, 둘 다 포함). 없으면 전체
    - Airflow DAG(airflow/dags/wiki_edits_daily.py)가 실행 날짜(logical date)를 두 옵션에 같은 값으로 넘김
- 입력 0건이면 --fail-if-empty 일 때 아무것도 쓰지 않고 종료 코드 3 으로 끝냄 (Airflow task 실패로 표시)
- 접속 정보는 .env 또는 환경 변수 (코드에 비밀번호 없음, 로그에 비밀번호 안 찍음)

실행 예 (Docker Compose, 프로젝트 폴더에서):
    docker compose run --rm spark spark/jobs/edits_hourly.py
    docker compose run --rm spark spark/jobs/edits_hourly.py --start-date 2026-12-16 --end-date 2026-12-17 --verify
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "consumer"))

import consume_edits  # noqa: E402  (load_env_file 재사용)

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType, IntegerType, LongType, StringType, StructField, StructType,
)

SPARK_VERSION = "4.2.1"
POSTGRES_JDBC = "org.postgresql:postgresql:42.7.4"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}"

EXIT_EMPTY_INPUT = 3   # 입력 0건 (Airflow 쪽에서 재시도하지 않고 바로 실패 처리하는 데 사용)

log = logging.getLogger("edits_hourly")


class EmptyInput(Exception):
    """처리 범위에 입력이 없음"""

CHANGE_TYPES = ["edit", "new", "log", "categorize"]

# Kafka 메시지 값(JSON) 스키마. 시각은 문자열로 받아 직접 변환 (형식 오류를 rejected 로 남기기 위해)
RAW_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", StringType()),
    StructField("wiki", StringType()),
    StructField("change_type", StringType()),
    StructField("namespace", IntegerType()),
    StructField("title", StringType()),
    StructField("page_key", StringType()),
    StructField("is_bot", BooleanType()),
    StructField("is_minor", BooleanType()),
    StructField("user_hash", StringType()),
    StructField("len_old", IntegerType()),
    StructField("len_new", IntegerType()),
    StructField("rev_old", LongType()),
    StructField("rev_new", LongType()),
    StructField("ingested_at", StringType()),
])

# edits_received 를 읽을 때 쓰는 스키마 (JDBC customSchema). DB 메타데이터 대신 이 타입으로 읽음
JDBC_SCHEMA = (
    "event_id STRING, event_time TIMESTAMP, wiki STRING, change_type STRING, namespace INT, "
    "title STRING, page_key STRING, is_bot BOOLEAN, is_minor BOOLEAN, user_hash STRING, "
    "len_old INT, len_new INT, rev_old BIGINT, rev_new BIGINT, ingested_at TIMESTAMP, "
    "kafka_partition INT, kafka_offset BIGINT"
)
JDBC_COLUMNS = [c.split()[0] for c in JDBC_SCHEMA.split(", ")]

# 정규화 후 공통 컬럼 순서 (두 입력 모두 이 모양으로 맞춤)
COLUMNS = JDBC_COLUMNS

# 집계 결과 컬럼 (event_date 는 폴더 이름으로 들어감)
AGG_COLUMNS = ["hour_start", "wiki", "page_key", "title", "edits", "human_edits", "bot_edits", "editors",
               "is_new_page", "net_bytes", "gross_bytes", "first_edit", "last_edit", "event_date"]


# ---------------------------------------------------------------------------
# Spark·입력
# ---------------------------------------------------------------------------
def build_spark(source: str, ivy_dir: str | None = None, extra_conf: dict | None = None) -> SparkSession:
    packages = [POSTGRES_JDBC] + ([KAFKA_PACKAGE] if source == "kafka" else [])
    b = (SparkSession.builder.appName("wiki-radar-edits-hourly")
         .master(os.environ.get("SPARK_MASTER", "local[*]"))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")   # 이번에 쓴 날짜 폴더만 교체
         .config("spark.jars.packages", ",".join(packages))
         .config("spark.ui.showConsoleProgress", "false"))
    if ivy_dir:
        b = b.config("spark.jars.ivy", ivy_dir)
    for k, v in (extra_conf or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def jdbc_options() -> dict:
    """접속 정보 (환경 변수). 비밀번호는 로그에 남기지 않음"""
    t = consume_edits.pg_target()
    return {
        "url": f"jdbc:postgresql://{t['host']}:{t['port']}/{t['dbname']}",
        "user": t["user"],
        "password": os.environ.get("POSTGRES_PASSWORD", ""),
        "driver": "org.postgresql.Driver",
    }


def time_range(start: date | None, end: date | None) -> tuple[datetime | None, datetime | None]:
    """UTC 날짜 범위 [start 00:00, end 다음날 00:00)"""
    lo = datetime(start.year, start.month, start.day, tzinfo=timezone.utc) if start else None
    hi = datetime(end.year, end.month, end.day, tzinfo=timezone.utc) + timedelta(days=1) if end else None
    return lo, hi


def read_postgres(spark: SparkSession, lo: datetime | None, hi: datetime | None) -> DataFrame:
    """edits_received → 공통 컬럼. 날짜 조건은 DB 에서 먼저 거름 (값은 datetime 에서 만든 고정 형식이라 주입 위험 없음)"""
    where = []
    if lo:
        where.append(f"event_time >= timestamptz '{lo.isoformat()}'")
    if hi:
        where.append(f"event_time < timestamptz '{hi.isoformat()}'")
    sql = f"select {', '.join(JDBC_COLUMNS)} from edits_received" + (f" where {' and '.join(where)}" if where else "")
    df = (spark.read.format("jdbc").options(**jdbc_options())
          .option("query", sql).option("customSchema", JDBC_SCHEMA).option("fetchsize", "5000").load())
    return df.withColumn("raw_value", F.lit(None).cast(StringType())).select(*COLUMNS, "raw_value")


def read_kafka(spark: SparkSession, bootstrap: str, topic: str,
               lo: datetime | None, hi: datetime | None) -> DataFrame:
    """토픽 전체(배치) → JSON 파싱(RAW_SCHEMA) → 공통 컬럼. 시각 변환 실패는 null → 규칙 검사에서 걸림"""
    kdf = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("endingOffsets", "latest")
           .load())
    parsed = kdf.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("j"),
    )
    df = parsed.select(
        *[F.col(f"j.{c}").alias(c) for c in RAW_SCHEMA.fieldNames() if c not in ("event_time", "ingested_at")],
        F.to_timestamp(F.col("j.event_time")).alias("event_time"),
        F.to_timestamp(F.col("j.ingested_at")).alias("ingested_at"),
        "kafka_partition", "kafka_offset", "raw_value",
    ).select(*COLUMNS, "raw_value")
    if lo:
        df = df.where(F.col("event_time").isNull() | (F.col("event_time") >= F.lit(lo)))
    if hi:
        df = df.where(F.col("event_time").isNull() | (F.col("event_time") < F.lit(hi)))
    return df


# ---------------------------------------------------------------------------
# 규칙 검사·중복 제거·집계 (입력과 무관한 순수 변환 → 테스트 대상)
# ---------------------------------------------------------------------------
def reject_reason() -> F.Column:
    """규칙을 어긴 첫 번째 이유 (통과하면 null)"""
    return (F.when(F.col("event_id").isNull() | (F.col("event_id") == ""), F.lit("missing event_id"))
            .when(F.col("event_time").isNull(), F.lit("missing or invalid event_time"))
            .when(F.col("wiki").isNull() | F.col("page_key").isNull() | (F.col("page_key") == ""),
                  F.lit("missing wiki or page_key"))
            .when(F.col("change_type").isNull() | ~F.col("change_type").isin(CHANGE_TYPES),
                  F.lit("invalid change_type"))
            .when(F.col("namespace").isNull() | F.col("is_bot").isNull(), F.lit("missing namespace or is_bot")))


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(규칙 통과, 규칙 위반) 으로 나눔"""
    marked = df.withColumn("reject_reason", reject_reason())
    valid = marked.where(F.col("reject_reason").isNull()).drop("reject_reason", "raw_value")
    rejected = marked.where(F.col("reject_reason").isNotNull())
    return valid, rejected


def dedupe(valid: DataFrame) -> DataFrame:
    """event_id 기준 1건. Kafka 에 먼저 들어온 메시지(파티션·offset 순)를 남김 → 실행마다 같은 행 선택"""
    w = Window.partitionBy("event_id").orderBy(F.col("kafka_partition").asc_nulls_last(),
                                               F.col("kafka_offset").asc_nulls_last())
    return valid.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")


def aggregate_hourly(events: DataFrame) -> DataFrame:
    """본문 문서의 편집·새 문서를 (wiki, page_key, 1시간) 단위로 집계"""
    diff = F.coalesce(F.col("len_new"), F.lit(0)) - F.coalesce(F.col("len_old"), F.lit(0))
    target = (events.where((F.col("namespace") == 0) & F.col("change_type").isin("edit", "new"))
              .withColumn("hour_start", F.date_trunc("hour", F.col("event_time")))
              .withColumn("diff", diff))
    agg = target.groupBy("hour_start", "wiki", "page_key").agg(
        F.max("title").alias("title"),
        F.count(F.lit(1)).alias("edits"),
        F.sum(F.when(~F.col("is_bot"), 1).otherwise(0)).alias("human_edits"),
        F.sum(F.when(F.col("is_bot"), 1).otherwise(0)).alias("bot_edits"),
        F.countDistinct(F.when(~F.col("is_bot"), F.col("user_hash"))).alias("editors"),
        F.max((F.col("change_type") == "new").cast("int")).cast("boolean").alias("is_new_page"),
        F.sum("diff").alias("net_bytes"),
        F.sum(F.abs("diff")).alias("gross_bytes"),
        F.min("event_time").alias("first_edit"),
        F.max("event_time").alias("last_edit"),
    )
    return (agg.withColumn("edits", F.col("edits").cast("int"))
            .withColumn("human_edits", F.col("human_edits").cast("int"))
            .withColumn("bot_edits", F.col("bot_edits").cast("int"))
            .withColumn("editors", F.col("editors").cast("int"))
            .withColumn("event_date", F.date_format("hour_start", "yyyy-MM-dd"))
            .select(*AGG_COLUMNS))


# ---------------------------------------------------------------------------
# 저장·건수·검증
# ---------------------------------------------------------------------------
def range_label(start: date | None, end: date | None) -> str:
    """규칙 위반 행 폴더 이름. 예: range=2026-12-15_2026-12-15, 날짜 지정 없으면 range=all"""
    if not start and not end:
        return "range=all"
    return f"range={start.isoformat() if start else 'min'}_{end.isoformat() if end else 'max'}"


def write_outputs(agg: DataFrame, rejected: DataFrame, out_dir: str, rejected_dir: str) -> None:
    """rejected_dir 은 처리 범위별 폴더(range_label) 까지 포함한 경로"""
    # 집계: 날짜 폴더 단위 동적 덮어쓰기 (집계 행 수가 작아 날짜마다 파일 1개로 모음)
    (agg.repartition("event_date").write.mode("overwrite").partitionBy("event_date").parquet(out_dir))
    # 규칙 위반 행: 같은 처리 범위 폴더만 교체 (날짜별 실행이 서로의 결과를 지우지 않음)
    (rejected.withColumn("raw_row", F.coalesce(F.col("raw_value"), F.to_json(F.struct(*COLUMNS))))
     .select("reject_reason", "kafka_partition", "kafka_offset", "raw_row")
     .coalesce(1).write.mode("overwrite").parquet(rejected_dir))


def read_back(spark: SparkSession, out_dir: str, dates: list[str]) -> DataFrame | None:
    """저장된 결과 중 이번 처리 날짜만 다시 읽음 (다시 돌렸을 때 늘지 않았는지 확인용)"""
    if not dates or not Path(out_dir).exists():
        return None
    return spark.read.parquet(out_dir).where(F.col("event_date").isin(dates))


VERIFY_SQL = """
select floor(extract(epoch from event_time) / 3600)::bigint as hour_epoch, wiki, page_key,
       count(*)::int as edits,
       count(*) filter (where not is_bot)::int as human_edits,
       count(*) filter (where is_bot)::int as bot_edits,
       count(distinct user_hash) filter (where not is_bot)::int as editors,
       bool_or(change_type = 'new') as is_new_page,
       sum(coalesce(len_new, 0) - coalesce(len_old, 0))::bigint as net_bytes,
       sum(abs(coalesce(len_new, 0) - coalesce(len_old, 0)))::bigint as gross_bytes
from edits
where namespace = 0 and change_type in ('edit', 'new') {where}
group by 1, 2, 3
"""
VERIFY_COLS = ["edits", "human_edits", "bot_edits", "editors", "is_new_page", "net_bytes", "gross_bytes"]


def verify_against_db(spark: SparkSession, written: DataFrame, lo: datetime | None, hi: datetime | None) -> dict:
    """PostgreSQL edits(Consumer 가 event_id 로 중복을 거른 테이블)를 SQL 로 같은 방식으로 집계해 전체 비교"""
    where = ""
    if lo:
        where += f" and event_time >= timestamptz '{lo.isoformat()}'"
    if hi:
        where += f" and event_time < timestamptz '{hi.isoformat()}'"
    db = (spark.read.format("jdbc").options(**jdbc_options())
          .option("query", VERIFY_SQL.format(where=where)).load())
    sp = written.withColumn("hour_epoch", (F.unix_timestamp("hour_start") / 3600).cast("long"))
    keys = ["hour_epoch", "wiki", "page_key"]
    a = sp.select(*keys, *[F.col(c).alias(f"s_{c}") for c in VERIFY_COLS])
    b = db.select(*keys, *[F.col(c).alias(f"d_{c}") for c in VERIFY_COLS])
    j = a.join(b, keys, "full_outer")
    diff = F.lit(False)
    for c in VERIFY_COLS:
        diff = diff | ~F.col(f"s_{c}").eqNullSafe(F.col(f"d_{c}"))
    bad = j.where(diff)
    return {"spark_rows": a.count(), "db_rows": b.count(), "mismatch_rows": bad.count(),
            "mismatch_examples": [r.asDict() for r in bad.limit(5).collect()]}


def to_markdown(c: dict) -> str:
    fmt = "{:,}".format
    lines = [
        "| 단계 | 건수 |",
        "|---|---|",
        f"| 입력 ({c['source']}) | {fmt(c['input'])} |",
        f"| 규칙 위반 (rejected) | {fmt(c['rejected'])} |",
        f"| 규칙 통과 | {fmt(c['valid'])} |",
        f"| 중복 제거 후 (event_id 고유) | {fmt(c['deduped'])} |",
        f"| 집계 대상 (본문 문서 편집·새 문서) | {fmt(c['agg_input'])} |",
        f"| 집계 결과 행 (문서 × 1시간) | {fmt(c['agg_rows'])} |",
        f"| 저장된 행 (처리 날짜, 다시 읽음) | {fmt(c['stored_rows'])} |",
    ]
    out = "\n".join(lines)
    out += f"\n\n- 처리 날짜(UTC): {', '.join(c['dates']) or '-'}"
    out += f"\n- 중복으로 걸러진 건수: {fmt(c['valid'] - c['deduped'])}"
    out += f"\n- 집계 편집 수 합계 = 집계 대상: {'일치' if c['agg_edits_sum'] == c['agg_input'] else '불일치'}" \
           f" ({fmt(c['agg_edits_sum'])})"
    if "verify" in c:
        v = c["verify"]
        out += (f"\n- DB(edits) 집계와 비교: Spark {fmt(v['spark_rows'])}행 / DB {fmt(v['db_rows'])}행 / "
                f"불일치 {fmt(v['mismatch_rows'])}행")
    return out


def run(args, spark: SparkSession | None = None) -> dict:
    lo, hi = time_range(args.start_date, args.end_date)
    own = spark is None
    if own:
        spark = build_spark(args.source, args.ivy_dir)
    t0 = time.monotonic()
    try:
        if args.source == "kafka":
            raw = read_kafka(spark, args.bootstrap, args.topic, lo, hi)
        else:
            raw = read_postgres(spark, lo, hi)
        raw = raw.cache()
        valid, rejected = split_valid(raw)
        deduped = dedupe(valid).cache()
        agg = aggregate_hourly(deduped).cache()

        counts = {
            "source": args.source,
            "range": [args.start_date.isoformat() if args.start_date else None,
                      args.end_date.isoformat() if args.end_date else None],
            "input": raw.count(),
        }
        if counts["input"] == 0 and args.fail_if_empty:
            # 아무것도 쓰지 않음 → 기존 결과 폴더 그대로 유지
            raise EmptyInput(
                f"입력 0건: {args.source} 의 event_time(UTC) {range_text(args.start_date, args.end_date)} 범위에 이벤트 없음. "
                "확인할 것: 수집기·Consumer 가 그 시간대에 돌았는지, 날짜(UTC 기준)를 잘못 넘기지 않았는지")
        counts.update({
            "rejected": rejected.count(),
            "valid": valid.count(),
            "deduped": deduped.count(),
            "agg_input": deduped.where((F.col("namespace") == 0) & F.col("change_type").isin("edit", "new")).count(),
            "agg_rows": agg.count(),
        })
        counts["agg_edits_sum"] = int(agg.agg(F.coalesce(F.sum("edits"), F.lit(0))).first()[0])
        counts["dates"] = sorted(r[0] for r in agg.select("event_date").distinct().collect())

        rejected_path = f"{args.rejected_dir.rstrip('/')}/{range_label(args.start_date, args.end_date)}"
        write_outputs(agg, rejected, args.out_dir, rejected_path)
        back = read_back(spark, args.out_dir, counts["dates"])
        counts["stored_rows"] = back.count() if back is not None else 0
        if args.verify and back is not None:
            counts["verify"] = verify_against_db(spark, back, lo, hi)
        counts["elapsed_sec"] = round(time.monotonic() - t0, 1)
        counts["finished_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        if args.report:
            Path(args.report).parent.mkdir(parents=True, exist_ok=True)
            Path(args.report).write_text(json.dumps(counts, ensure_ascii=False, indent=2, default=str),
                                         encoding="utf-8")
        print(to_markdown(counts))
        return counts
    finally:
        if own:
            spark.stop()


def range_text(start: date | None, end: date | None) -> str:
    return f"{start.isoformat() if start else '처음'} ~ {end.isoformat() if end else '끝'}"


def parse_date(s: str) -> date:
    return date.fromisoformat(s)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="편집 이벤트 중복 제거 + 문서별·1시간별 집계 (Spark)")
    p.add_argument("--source", choices=["postgres", "kafka"], default="postgres", help="입력 (기본 postgres)")
    p.add_argument("--start-date", type=parse_date, help="처리 시작 날짜 (UTC, 포함). 예: 2026-12-16")
    p.add_argument("--end-date", type=parse_date, help="처리 끝 날짜 (UTC, 포함)")
    p.add_argument("--out-dir", default="data/curated/edits_hourly", help="집계 결과 Parquet 폴더")
    p.add_argument("--rejected-dir", default="data/curated/edits_hourly_rejected", help="규칙 위반 행 Parquet 폴더")
    p.add_argument("--report", default="logs/spark_edits_hourly_report.json", help="건수 기록 JSON (빈 값이면 안 씀)")
    p.add_argument("--verify", action="store_true", help="DB edits 테이블 SQL 집계와 전체 비교")
    p.add_argument("--fail-if-empty", action="store_true",
                   help=f"입력 0건이면 아무것도 쓰지 않고 종료 코드 {EXIT_EMPTY_INPUT} 으로 끝냄 (Airflow 에서 사용)")
    p.add_argument("--env-file", default=".env", help="접속 정보 파일 (기본 .env)")
    p.add_argument("--bootstrap", help="Kafka 주소 (기본: KAFKA_BOOTSTRAP 또는 localhost:9092)")
    p.add_argument("--topic", help="Kafka 토픽 (기본: KAFKA_TOPIC 또는 wiki.edits)")
    p.add_argument("--ivy-dir", default=os.environ.get("SPARK_IVY_DIR"), help="Spark 패키지(JDBC·Kafka jar) 내려받기 폴더")
    a = p.parse_args(argv)
    if a.start_date and a.end_date and a.start_date > a.end_date:
        p.error("--start-date 가 --end-date 보다 뒤임")
    consume_edits.load_env_file(Path(a.env_file))
    a.bootstrap = a.bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    a.topic = a.topic or os.environ.get("KAFKA_TOPIC", "wiki.edits")
    return a


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    log.info("처리 시작: source=%s 범위(UTC)=%s", args.source, range_text(args.start_date, args.end_date))
    try:
        run(args)
    except EmptyInput as e:
        log.error("%s", e)
        return EXIT_EMPTY_INPUT
    return 0


if __name__ == "__main__":
    sys.exit(main())
