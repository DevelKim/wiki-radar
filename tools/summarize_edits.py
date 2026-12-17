"""
수집된 편집 이벤트 요약 (데이터 명세서 수치 작성용)

data/raw/edits/ 와 data/rejected/edits/ 를 읽어 건수·빈도·분포·null 패턴·중복·크기를
Markdown 표로 출력합니다. 표준 라이브러리만 사용합니다. (Python 3.10 이상)

실행 예:
    python tools/summarize_edits.py
    python tools/summarize_edits.py --from 2026-12-14T11:00:00Z --to 2026-12-14T12:00:00Z
    python tools/summarize_edits.py > docs/collect_summary.md
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

NULLABLE = ["is_minor", "user_hash", "len_old", "len_new", "rev_old", "rev_new"]
# namespace 번호 → 이름 (자주 나오는 것만)
NS_NAMES = {0: "일반 문서", 1: "토론", 2: "사용자", 3: "사용자토론", 4: "위키백과",
            6: "파일", 10: "틀", 14: "분류", 118: "초안"}


def parse_dt(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def load_jsonl(base: Path):
    """폴더 아래 모든 .jsonl을 읽어 (레코드 목록, 읽기 실패 줄 수, 파일 목록)을 돌려줍니다."""
    rows, bad = [], 0
    files = sorted(base.rglob("*.jsonl")) if base.exists() else []
    for f in files:
        with f.open(encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    bad += 1
    return rows, bad, files


def pct(n: int, total: int) -> str:
    return f"{n / total * 100:.1f}%" if total else "-"


def kst(dt: datetime) -> str:
    return (dt + timedelta(hours=9)).strftime("%Y-%m-%d %H:%M")


def summarize(data_dir: Path, t_from: datetime | None, t_to: datetime | None) -> str:
    out: list[str] = []
    w = out.append

    raw_rows, raw_bad, raw_files = load_jsonl(data_dir / "raw" / "edits")
    rej_rows, _, _ = load_jsonl(data_dir / "rejected" / "edits")

    # 기간 필터 (event_time 기준, from 이상 to 미만)
    rows = []
    for r in raw_rows:
        t = parse_dt(r["event_time"])
        if (t_from and t < t_from) or (t_to and t >= t_to):
            continue
        r["_t"] = t
        rows.append(r)

    w("# 편집 이벤트 수집 요약")
    w("")
    w(f"- 생성 시각: {datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}")
    w(f"- 대상 폴더: `{data_dir / 'raw' / 'edits'}` (파일 {len(raw_files)}개)")
    if t_from or t_to:
        w(f"- 기간 필터 (event_time, UTC): {t_from or '처음'} 이상 ~ {t_to or '끝'} 미만")
    if raw_bad:
        w(f"- **경고**: 읽을 수 없는 줄 {raw_bad}개 (파일 손상 가능성)")
    w("")

    total = len(rows)
    if total == 0:
        w("대상 레코드가 없습니다.")
        return "\n".join(out)

    # ---- 1. 기간과 빈도 -------------------------------------------------
    t_min = min(r["_t"] for r in rows)
    t_max = max(r["_t"] for r in rows)
    first_min = t_min.replace(second=0, microsecond=0)
    last_min = t_max.replace(second=0, microsecond=0)
    n_minutes = int((last_min - first_min).total_seconds() // 60) + 1

    per_min = Counter(r["_t"].replace(second=0, microsecond=0) for r in rows)
    series = [per_min.get(first_min + timedelta(minutes=i), 0) for i in range(n_minutes)]
    # 처음·끝 분은 일부만 수집됐을 수 있어 최소·최대·중앙값에서 제외
    inner = series[1:-1] if n_minutes > 2 else series

    w("## 1. 기간과 발생 빈도")
    w("")
    w("| 항목 | 값 |")
    w("|---|---|")
    w(f"| 첫 이벤트 | {t_min:%Y-%m-%d %H:%M:%S} UTC (KST {kst(t_min)}) |")
    w(f"| 마지막 이벤트 | {t_max:%Y-%m-%d %H:%M:%S} UTC (KST {kst(t_max)}) |")
    w(f"| 기간 | {n_minutes}분 |")
    w(f"| 총 건수 | {total:,} |")
    w(f"| 분당 평균 | {total / n_minutes:.1f} |")
    w(f"| 분당 중앙값 / 최소 / 최대 | {statistics.median(inner):.0f} / {min(inner)} / {max(inner)} |")
    w(f"| 이벤트가 0건인 분 | {sum(1 for c in inner if c == 0)}분 |")
    w(f"| 하루 추정 (분당 평균 × 1,440) | 약 {total / n_minutes * 1440:,.0f}건 (**추정**) |")
    w("")

    per_hour = Counter(r["_t"].replace(minute=0, second=0, microsecond=0) for r in rows)
    if len(per_hour) > 1:
        w("**시간별 건수**")
        w("")
        w("| 시간 (UTC) | 시간 (KST) | 건수 |")
        w("|---|---|---|")
        for h in sorted(per_hour):
            w(f"| {h:%Y-%m-%d %H}시 | {kst(h)[:13]}시 | {per_hour[h]:,} |")
        w("")

    # ---- 2. 분포 -------------------------------------------------------
    w("## 2. 분포")
    w("")
    types = Counter(r["change_type"] for r in rows)
    bot_by_type = Counter(r["change_type"] for r in rows if r.get("is_bot"))
    w("| change_type | 건수 | 비율 | 그중 봇 |")
    w("|---|---|---|---|")
    for t, c in types.most_common():
        w(f"| {t} | {c:,} | {pct(c, total)} | {bot_by_type[t]:,} ({pct(bot_by_type[t], c)}) |")
    bots = sum(1 for r in rows if r.get("is_bot"))
    w(f"| **합계** | **{total:,}** | 100% | **{bots:,} ({pct(bots, total)})** |")
    w("")

    ns = Counter(r["namespace"] for r in rows)
    w("| namespace | 이름 | 건수 | 비율 |")
    w("|---|---|---|---|")
    for n, c in ns.most_common(10):
        w(f"| {n} | {NS_NAMES.get(n, '-')} | {c:,} | {pct(c, total)} |")
    if len(ns) > 10:
        rest = sum(c for n, c in ns.most_common()[10:])
        w(f"| 기타 {len(ns) - 10}종 | | {rest:,} | {pct(rest, total)} |")
    w("")

    pages = Counter(r["page_key"] for r in rows if r["namespace"] == 0 and r["change_type"] in ("edit", "new"))
    if pages:
        w("**일반 문서(namespace 0) 편집이 많은 문서 상위 5개** (edit·new, 봇 포함)")
        w("")
        w("| 문서 | 건수 |")
        w("|---|---|")
        for p, c in pages.most_common(5):
            w(f"| {p} | {c} |")
        w("")

    # ---- 3. null 패턴 --------------------------------------------------
    w("## 3. change_type별 null 비율")
    w("")
    w("| change_type | " + " | ".join(NULLABLE) + " |")
    w("|---|" + "---|" * len(NULLABLE))
    by_type = defaultdict(list)
    for r in rows:
        by_type[r["change_type"]].append(r)
    for t, rs in sorted(by_type.items(), key=lambda kv: -len(kv[1])):
        cells = []
        for f in NULLABLE:
            n = sum(1 for r in rs if r.get(f) is None)
            cells.append("0%" if n == 0 else ("100%" if n == len(rs) else pct(n, len(rs))))
        w(f"| {t} ({len(rs)}) | " + " | ".join(cells) + " |")
    w("")

    # ---- 4. 식별·품질 --------------------------------------------------
    w("## 4. 식별과 품질")
    w("")
    ids = Counter(r["event_id"] for r in rows)
    dup_ids = {k: v for k, v in ids.items() if v > 1}
    lags = [(parse_dt(r["ingested_at"]) - r["_t"]).total_seconds() for r in rows]
    neg_len = sum(1 for r in rows for f in ("len_old", "len_new") if (r.get(f) or 0) < 0)
    future = sum(1 for x in lags if x < -60)

    w("| 항목 | 값 |")
    w("|---|---|")
    w(f"| 고유 event_id | {len(ids):,} |")
    w(f"| 중복된 event_id | {len(dup_ids):,}개 (추가로 들어온 줄 {sum(v - 1 for v in dup_ids.values()):,}개) |")
    w(f"| 수집 지연 (ingested_at − event_time) 중앙값 / 최대 | {statistics.median(lags):.1f}초 / {max(lags):.1f}초 |")
    w(f"| 수집 지연 60초 초과 | {sum(1 for x in lags if x > 60):,}건 (이어 받기로 밀린 구간을 받은 경우 포함) |")
    w(f"| event_time이 수집 시각보다 1분 넘게 미래 | {future:,}건 |")
    w(f"| len_old·len_new 음수 | {neg_len:,}건 |")
    w(f"| rejected 건수 (기간 필터 미적용, 전체) | {len(rej_rows):,} |")
    w("")
    if rej_rows:
        w("| rejected 사유 | 건수 |")
        w("|---|---|")
        for reason, c in Counter(r.get("reason", "?").split(":")[0] for r in rej_rows).most_common():
            w(f"| {reason} | {c:,} |")
        w("")

    # ---- 5. 크기 -------------------------------------------------------
    size = sum(f.stat().st_size for f in raw_files)
    all_count = len(raw_rows)
    avg = size / all_count if all_count else 0
    w("## 5. 저장 크기")
    w("")
    w("| 항목 | 값 |")
    w("|---|---|")
    w(f"| raw 파일 전체 크기 (기간 필터 미적용) | {size / 1024:,.1f} KB ({all_count:,}건) |")
    w(f"| 레코드 1건 평균 | {avg:,.0f} 바이트 |")
    w(f"| 하루 추정 크기 | 약 {total / n_minutes * 1440 * avg / 1024 / 1024:,.1f} MB (**추정**) |")
    w("")
    return "\n".join(out)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="수집된 편집 이벤트 요약")
    p.add_argument("--data-dir", default="data", help="수집기 --out-dir 과 같은 폴더")
    p.add_argument("--from", dest="t_from", help="시작 시각 (이상), 예: 2026-12-14T11:00:00Z")
    p.add_argument("--to", dest="t_to", help="끝 시각 (미만), 예: 2026-12-14T12:00:00Z")
    return p.parse_args(argv)


if __name__ == "__main__":
    a = parse_args()
    # Windows 콘솔에서 한글이 깨지지 않도록 UTF-8로 출력
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    print(summarize(
        Path(a.data_dir),
        parse_dt(a.t_from) if a.t_from else None,
        parse_dt(a.t_to) if a.t_to else None,
    ))
