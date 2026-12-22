"""
저장된 edits_hourly Parquet 확인용: 편집 수 많은 순으로 N행 출력 + 원본과 직접 비교할 SQL 출력

- 결과 한 줄을 골라 원본(edits_received)에서 직접 센 값과 같은지 확인할 때 사용
- 출력 SQL 은 event_id 고유 개수를 셈 → 다시 보낸 중복이 있어도 집계 값과 같아야 함

실행 예:
    docker compose run --rm spark spark/jobs/show_edits_hourly.py --date 2026-12-15 --top 5
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CHECK_SQL = """select count(*) as received_rows,
       count(distinct event_id) as edits,
       count(distinct user_hash) filter (where not is_bot) as editors
from edits_received
where wiki = '{wiki}' and page_key = '{page_key}'
  and namespace = 0 and change_type in ('edit', 'new')
  and event_time >= timestamptz '{start}' and event_time < timestamptz '{start}' + interval '1 hour';"""


def main(argv=None):
    p = argparse.ArgumentParser(description="edits_hourly 결과 상위 행 보기")
    p.add_argument("--dir", default="data/curated/edits_hourly")
    p.add_argument("--date", type=date.fromisoformat, help="event_date (UTC). 없으면 전체")
    p.add_argument("--top", type=int, default=5)
    a = p.parse_args(argv)

    spark = (SparkSession.builder.master("local[*]").appName("show-edits-hourly")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.parquet(a.dir)
    if a.date:
        df = df.where(F.col("event_date") == F.lit(a.date.isoformat()))
    print(f"행 수: {df.count():,}")
    rows = df.orderBy(F.desc("edits"), "hour_start", "page_key").limit(a.top).collect()
    for r in rows:
        print(f"{r.hour_start:%Y-%m-%dT%H:%MZ} {r.wiki} {r.page_key} edits={r.edits} human={r.human_edits} "
              f"bot={r.bot_edits} editors={r.editors} net={r.net_bytes} gross={r.gross_bytes}")
    if rows:
        r = rows[0]
        # 문서 이름의 작은따옴표는 SQL 문자열 규칙대로 두 번 씀 (출력용 SQL, 직접 실행하지 않음)
        print("\n-- 첫 행 원본 확인 SQL (DBeaver 또는 psql 에서 실행)")
        print(CHECK_SQL.format(wiki=r.wiki, page_key=r.page_key.replace("'", "''"),
                               start=f"{r.hour_start:%Y-%m-%dT%H:%M:%S}Z"))
    spark.stop()


if __name__ == "__main__":
    main()
