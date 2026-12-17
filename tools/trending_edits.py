"""
편집 급상승 문서 찾기 (PostgreSQL edits 테이블 기준)

- 대상: 본문 문서(namespace 0), 사람의 편집·새 문서 (봇·분류 정리·기록 제외)
- 최근 구간(기본 24시간)과 바로 앞 평소 구간(기본 48시간)을 비교
    - expected: 평소 편집 수를 최근 구간 길이로 환산한 기대값
    - score = (최근 편집 수 − expected) / √(expected + 1) → 평소에도 편집이 많은 문서는 점수가 덜 오름
- 걸러내는 규칙
    - 편집자 수(user_hash 고유 개수)·편집 수 하한 → 한두 사람의 개인 작업 제외
    - 점수 하한(기본 2.0) → 편집이 많아도 평소 수준이면 급상승 아님 (예: 연도 문서, 정기 방송 문서)
    - 되돌림 반복 → 본 표에서 빼고 "되돌림 반복 문서 (참고)" 표로 따로 출력
        - 되돌림 편집: 편집 후 길이가 같은 문서의 최근 구간 이전 편집의 편집 전 길이와 같음 (예전 상태로 복귀)
            - 길이 변화 0 인 편집은 되돌림으로 세지 않음 (같은 길이로 문장만 고친 경우)
        - 순변화 비율 = |바이트 변화 합| ÷ 바이트 변화 절댓값 합 (내용이 결과적으로 바뀐 정도)
        - 순변화 비율 < 0.2 이고 되돌림 비중 ≥ 0.3 이면 되돌림 반복으로 분류
            - 비율만 보면 고쳐 쓰기(추가·삭제 혼합)로 합계가 0 에 가까운 정상 문서까지 빠짐 → 되돌림 비중을 함께 봄
        - 되돌림 반복도 관심의 신호일 수 있음 (예: 큰 내용 추가 후 삭제·복구 반복) → 버리지 않고 참고 표로 보여 줌
- 기준 시각: 기본은 DB 의 마지막 이벤트 시각 (밀린 데이터를 받는 중이어도 그 시점 기준)
- 기준값(편집자 3명, 편집 4건, 점수 2.0, 비율 0.2, 되돌림 0.3)은 2026-12-17 kowiki 데이터를 보고 정한 출발점
    - 데이터가 쌓이면 실제 뉴스와 비교해 다시 조정
- 조회만 함 (DB 변경 없음)

실행 예:
    python tools/trending_edits.py
    python tools/trending_edits.py --recent-hours 6 --min-editors 2
    python tools/trending_edits.py --min-score -99 --min-net-ratio 0   # 점수·되돌림 규칙 끄고 비교
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "consumer"))

import consume_edits  # noqa: E402  (load_env_file, pg_connect 재사용)

SQL = """
with ref as (
  select coalesce(%(at)s::timestamptz, max(event_time)) as t from edits
),
base as (
  select e.wiki, e.page_key, e.title, e.event_time, e.user_hash, e.change_type, e.len_old, e.len_new,
         coalesce(e.len_new, 0) - coalesce(e.len_old, 0) as diff
  from edits e, ref
  where e.namespace = 0 and e.change_type in ('edit', 'new') and not e.is_bot
    and e.event_time >  ref.t - make_interval(hours => %(recent_h)s + %(base_h)s)
    and e.event_time <= ref.t
),
recent_edits as (   -- 최근 구간 편집 + 되돌림 여부
  select b.*,
         b.diff <> 0 and exists (
           select 1 from base p
           where p.wiki = b.wiki and p.page_key = b.page_key
             and p.event_time > ref.t - make_interval(hours => %(recent_h)s)
             and p.event_time < b.event_time
             and p.len_old = b.len_new
         ) as is_revert
  from base b, ref
  where b.event_time > ref.t - make_interval(hours => %(recent_h)s)
),
recent as (
  select r.wiki, r.page_key, max(r.title) as title, count(*) as edits,
         count(distinct r.user_hash) as editors, bool_or(r.change_type = 'new') as is_new,
         count(*) filter (where r.is_revert) as reverts,
         sum(r.diff) as net_bytes, sum(abs(r.diff)) as gross_bytes, max(r.event_time) as last_edit
  from recent_edits r
  group by r.wiki, r.page_key
),
past as (
  select b.wiki, b.page_key, count(*) * %(recent_h)s::numeric / %(base_h)s as expected
  from base b, ref
  where b.event_time <= ref.t - make_interval(hours => %(recent_h)s)
  group by b.wiki, b.page_key
),
scored as (
  select r.*, coalesce(x.expected, 0) as expected,
         (r.edits - coalesce(x.expected, 0)) / sqrt(coalesce(x.expected, 0) + 1) as raw_score,
         coalesce(abs(r.net_bytes)::numeric / nullif(r.gross_bytes, 0), 1) as net_ratio
  from recent r left join past x using (wiki, page_key)
)
select s.title, s.edits, s.editors, s.is_new,
       round(s.expected, 1) as expected, round(s.raw_score, 1) as score,
       s.net_bytes, s.gross_bytes, round(s.net_ratio, 2) as net_ratio,
       s.reverts, round(s.reverts::numeric / s.edits, 2) as revert_share,
       s.last_edit, (select t from ref) as ref_time
from scored s
where s.editors >= %(min_editors)s and s.edits >= %(min_edits)s and s.raw_score >= %(min_score)s
order by s.raw_score desc, s.editors desc, s.title
"""

COLUMNS = ["title", "edits", "editors", "is_new", "expected", "score", "net_bytes", "gross_bytes",
           "net_ratio", "reverts", "revert_share", "last_edit", "ref_time"]


def to_kst(dt: datetime) -> str:
    """aware datetime → 'MM-DD HH:MM' (KST, 표시용)"""
    return (dt.astimezone(timezone.utc) + timedelta(hours=9)).strftime("%m-%d %H:%M")


def query(conn, args) -> list[dict]:
    """편집자·편집 수·점수 조건을 넘는 문서 전체 (되돌림 분류 전)"""
    params = {
        "at": args.at, "recent_h": args.recent_hours, "base_h": args.base_hours,
        "min_editors": args.min_editors, "min_edits": args.min_edits, "min_score": args.min_score,
    }
    return [dict(zip(COLUMNS, row)) for row in conn.execute(SQL, params).fetchall()]


def is_revert_loop(row: dict, args) -> bool:
    """내용이 결과적으로 거의 안 바뀌었고, 그 이유가 되돌림인 문서"""
    return float(row["net_ratio"]) < args.min_net_ratio and float(row["revert_share"]) >= args.revert_share


def split_rows(rows: list[dict], args) -> tuple[list[dict], list[dict]]:
    """(급상승 문서, 되돌림 반복 문서) 로 나눔. 각각 limit 적용"""
    trending = [r for r in rows if not is_revert_loop(r, args)]
    loops = [r for r in rows if is_revert_loop(r, args)]
    return trending[:args.limit], loops[:args.limit]


def escape_md(s: str) -> str:
    """Markdown 표 깨짐 방지 (문서 제목에 | 가 들어갈 수 있음)"""
    return str(s).replace("|", "\\|")


def to_markdown(rows: list[dict], args) -> str:
    trending, loops = split_rows(rows, args)
    ref = rows[0]["ref_time"] if rows else None
    out = [f"- 기준 시각 {to_kst(ref) if ref else '-'} KST, 최근 {args.recent_hours}시간 vs 직전 {args.base_hours}시간",
           f"- 조건: 편집자 {args.min_editors}명 이상, 편집 {args.min_edits}건 이상, 점수 {args.min_score} 이상",
           f"- 되돌림 반복 분류: 순변화 비율 {args.min_net_ratio} 미만 그리고 되돌림 비중 {args.revert_share} 이상",
           ""]
    if trending:
        out += ["| 순위 | 문서 | 편집 | 편집자 | 새 문서 | 평소 기대값 | 점수 | 순변화(바이트) | 순변화 비율 | 되돌림 | 마지막 편집 (KST) |",
                "|---|---|---|---|---|---|---|---|---|---|---|"]
        for i, r in enumerate(trending, 1):
            out.append(f"| {i} | {escape_md(r['title'])} | {r['edits']} | {r['editors']} | {'O' if r['is_new'] else ''} | "
                       f"{r['expected']} | {r['score']} | {r['net_bytes']:+,} | {r['net_ratio']} | "
                       f"{r['reverts']}/{r['edits']} | {to_kst(r['last_edit'])} |")
    else:
        out.append("조건을 넘는 문서 없음 → --min-editors, --min-edits 를 낮추거나 --recent-hours 를 늘려 볼 것")
    if loops:
        out += ["", "되돌림 반복 문서 (참고, 위 순위에서 제외)", "",
                "| 문서 | 편집 | 편집자 | 점수 | 변화 총량(바이트) | 순변화 비율 | 되돌림 | 마지막 편집 (KST) |",
                "|---|---|---|---|---|---|---|---|"]
        for r in loops:
            out.append(f"| {escape_md(r['title'])} | {r['edits']} | {r['editors']} | {r['score']} | "
                       f"{r['gross_bytes']:,} | {r['net_ratio']} | {r['reverts']}/{r['edits']} | {to_kst(r['last_edit'])} |")
    return "\n".join(out)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="편집 급상승 문서 찾기")
    p.add_argument("--env-file", default=".env", help="접속 정보 파일 (기본 .env)")
    p.add_argument("--pg-schema", default="public", help="PostgreSQL 스키마")
    p.add_argument("--at", help="기준 시각 (기본: DB 마지막 이벤트 시각). 예: 2026-12-17T12:00:00+09:00")
    p.add_argument("--recent-hours", type=int, default=24, help="최근 구간 길이(시간)")
    p.add_argument("--base-hours", type=int, default=48, help="평소 구간 길이(시간), 최근 구간 바로 앞")
    p.add_argument("--min-editors", type=int, default=3, help="최근 구간 편집자 수 하한")
    p.add_argument("--min-edits", type=int, default=4, help="최근 구간 편집 수 하한")
    p.add_argument("--min-score", type=float, default=2.0, help="점수 하한 (평소 수준 문서 제외)")
    p.add_argument("--min-net-ratio", type=float, default=0.2,
                   help="이 값 미만이면 되돌림 반복 후보 (0 이면 되돌림 분류 끔)")
    p.add_argument("--revert-share", type=float, default=0.3, help="되돌림 비중이 이 값 이상이면 되돌림 반복")
    p.add_argument("--limit", type=int, default=20, help="표마다 출력할 문서 수")
    a = p.parse_args(argv)
    if a.recent_hours <= 0 or a.base_hours <= 0:
        p.error("--recent-hours, --base-hours 는 1 이상")
    if a.at:
        a.at = datetime.fromisoformat(a.at.replace("Z", "+00:00"))
        if a.at.tzinfo is None:
            a.at = a.at.replace(tzinfo=timezone.utc)
    consume_edits.load_env_file(Path(a.env_file))
    return a


if __name__ == "__main__":
    a = parse_args()
    conn = consume_edits.pg_connect(a.pg_schema)
    try:
        print(to_markdown(query(conn, a), a))
    finally:
        conn.close()
