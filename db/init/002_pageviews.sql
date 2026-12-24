-- wiki-radar 시간별 조회수 스키마 (PostgreSQL 16 기준, 12 이상에서 동작)
-- - 새 DB: Docker Compose 첫 실행 시 /docker-entrypoint-initdb.d 에서 001 다음으로 자동 실행
-- - 이미 쓰던 DB: loader/load_pageviews.py 가 적재 전에 이 파일을 실행 (IF NOT EXISTS → 여러 번 실행해도 안전)
-- - 되돌리기: DROP TABLE pageviews_hourly, pageviews_load_log; (다른 테이블과 연결 없음)

-- 1) 문서별 1시간 조회수 (데스크톱 ko + 모바일 웹 ko.m 를 합친 값)
--    - hour_start = 조회수 파일 시각 - 1시간 (UTC). 편집 집계(edits_hourly)의 hour_start 와 같은 기준
--    - 같은 시간을 다시 적재하면 그 시간 행을 지우고 다시 넣음 (loader 가 한 트랜잭션으로 처리)
--    - 합계 조회수가 min_views(기본 2) 이상인 문서만 저장. 없는 행 = 그 시간 조회수 min_views 미만
--      (2026-12-15 실측: 조회수 1 인 행이 76% → 전부 넣으면 하루 약 270MB, 2 이상만 넣으면 약 1/4)
--      걸러진 문서 수·조회수는 pageviews_load_log 에 남기고, 원본 파일(data/raw/pageviews)은 그대로 보관
CREATE TABLE IF NOT EXISTS pageviews_hourly (
    hour_start      timestamptz NOT NULL,
    wiki            text        NOT NULL,          -- kowiki (편집 데이터와 같은 위키 이름)
    page_key        text        NOT NULL,          -- 제목 공백 → _ (편집 데이터 page_key 와 같은 형식)
    views_desktop   integer     NOT NULL DEFAULT 0,
    views_mobile    integer     NOT NULL DEFAULT 0,
    views           integer     NOT NULL,          -- 합계
    PRIMARY KEY (hour_start, wiki, page_key)
);
-- 문서 하나의 시간 흐름 조회용 (급상승 판단: 같은 문서의 최근 vs 평소)
CREATE INDEX IF NOT EXISTS pageviews_wiki_page_hour ON pageviews_hourly (wiki, page_key, hour_start);

-- 2) 시간별 적재 기록 (건수 점검용, 시간마다 1행)
CREATE TABLE IF NOT EXISTS pageviews_load_log (
    hour_start      timestamptz PRIMARY KEY,
    source_file     text        NOT NULL,          -- 위키미디어 원본 파일 이름
    raw_rows        integer     NOT NULL,          -- 원본에서 걸러 저장한 줄 수 (ko + ko.m)
    min_views       integer     NOT NULL,          -- 적재 기준 (이 값 이상인 문서만 적재)
    pages_all       integer     NOT NULL,          -- 데스크톱·모바일을 합친 전체 문서 수
    views_all       bigint      NOT NULL,          -- 전체 조회수 합계
    pages           integer     NOT NULL,          -- 적재한 문서 수 = pageviews_hourly 행 수
    views_sum       bigint      NOT NULL,          -- 적재한 조회수 합계
    loaded_at       timestamptz NOT NULL DEFAULT now()
);
