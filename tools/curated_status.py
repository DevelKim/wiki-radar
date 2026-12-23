"""
날짜별 집계 결과 상태 확인 (표준 라이브러리만 사용, Spark 불필요)

- data/curated/edits_hourly/event_date=*/ 의 Parquet 파일 이름·수정 시각
    - Spark 는 다시 쓸 때마다 새 파일 이름(UUID)을 만듦 → 파일 이름·시각이 그대로면 그 날짜는 다시 쓰이지 않은 것
- logs/spark_reports/edits_hourly_<날짜>.json 의 건수 (Airflow 가 날짜별로 남긴 Spark 건수 기록)
- 출력: Markdown 표 → docs 에 그대로 붙일 수 있음

실행 예:
    python tools/curated_status.py
    python tools/curated_status.py --label "Clear 전"
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path


def collect(out_dir: Path, report_dir: Path) -> list[dict]:
    dates = {p.name.split("=", 1)[1] for p in out_dir.glob("event_date=*") if p.is_dir()}
    dates |= {p.stem.removeprefix("edits_hourly_") for p in report_dir.glob("edits_hourly_*.json")}
    rows = []
    for d in sorted(dates):
        files = sorted((out_dir / f"event_date={d}").glob("*.parquet"))
        rep = report_dir / f"edits_hourly_{d}.json"
        r = json.loads(rep.read_text(encoding="utf-8")) if rep.exists() else {}
        rows.append({
            "date": d,
            "files": len(files),
            # part-00000-<UUID>.c000.snappy.parquet → UUID 앞 8자리만 표시
            "file_ids": ",".join(f.name.split("-")[2][:8] if f.name.count("-") >= 2 else f.name for f in files) or "-",
            "written_at": max((datetime.fromtimestamp(f.stat().st_mtime, timezone.utc) for f in files),
                              default=None),
            "input": r.get("input"), "deduped": r.get("deduped"), "agg_rows": r.get("agg_rows"),
            "verify": (r.get("verify") or {}).get("mismatch_rows"),
            "finished_at": r.get("finished_at"),
        })
    return rows


def to_markdown(rows: list[dict], label: str | None) -> str:
    def f(v):
        return "-" if v is None else (f"{v:,}" if isinstance(v, int) else str(v))

    out = [f"#### {label}", ""] if label else []
    out += ["| 날짜 (UTC) | 입력 | 중복 제거 후 | 집계 행 | DB 비교 불일치 | Parquet 파일 | 파일 ID | 파일 쓴 시각 (UTC) |",
            "|---|---|---|---|---|---|---|---|"]
    for r in rows:
        w = r["written_at"].strftime("%Y-%m-%dT%H:%M:%SZ") if r["written_at"] else "-"
        out.append(f"| {r['date']} | {f(r['input'])} | {f(r['deduped'])} | {f(r['agg_rows'])} | {f(r['verify'])} "
                   f"| {r['files']} | {r['file_ids']} | {w} |")
    return "\n".join(out)


def main(argv=None):
    p = argparse.ArgumentParser(description="날짜별 집계 결과·건수 기록 확인")
    p.add_argument("--out-dir", default="data/curated/edits_hourly")
    p.add_argument("--report-dir", default="logs/spark_reports")
    p.add_argument("--label")
    a = p.parse_args(argv)
    print(to_markdown(collect(Path(a.out_dir), Path(a.report_dir)), a.label))


if __name__ == "__main__":
    main()
