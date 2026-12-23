"""
Airflow 메타데이터 DB 준비·접속 주소 출력

- 같은 PostgreSQL 인스턴스 안에 별도 DB(기본 airflow)를 씀 → wiki_radar 데이터와 분리
- create: DB 가 없으면 만듦 (POSTGRES_USER 가 DB 생성 권한이 있어야 함. Docker postgres 이미지의 기본 사용자는 있음)
- url: SQLAlchemy 접속 주소를 표준 출력으로 냄
    - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD 로 호출 → 비밀번호를 compose 파일·설정 파일에 적지 않음
    - 비밀번호의 특수문자(@ : / 등)는 URL 인코딩
"""

from __future__ import annotations

import os
import sys
from urllib.parse import quote


def target() -> dict:
    return {
        "host": os.environ.get("PG_HOST", "localhost"),
        "port": int(os.environ.get("PG_PORT", "5432")),
        "user": os.environ.get("POSTGRES_USER", "wiki"),
        "password": os.environ.get("POSTGRES_PASSWORD", ""),
        "dbname": os.environ.get("AIRFLOW_DB", "airflow"),
    }


def url(t: dict) -> str:
    return (f"postgresql+psycopg2://{quote(t['user'], safe='')}:{quote(t['password'], safe='')}"
            f"@{t['host']}:{t['port']}/{quote(t['dbname'], safe='')}")


def create(t: dict) -> None:
    import psycopg2
    from psycopg2 import sql

    conn = psycopg2.connect(host=t["host"], port=t["port"], user=t["user"], password=t["password"],
                            dbname=os.environ.get("POSTGRES_DB", "wiki_radar"), connect_timeout=10)
    conn.autocommit = True   # CREATE DATABASE 는 트랜잭션 안에서 못 함
    try:
        with conn.cursor() as cur:
            cur.execute("select 1 from pg_database where datname = %s", (t["dbname"],))
            if cur.fetchone():
                print(f"Airflow 메타데이터 DB 있음: {t['dbname']}")
                return
            cur.execute(sql.SQL("create database {}").format(sql.Identifier(t["dbname"])))
            print(f"Airflow 메타데이터 DB 생성: {t['dbname']}")
    finally:
        conn.close()


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "url":
        sys.stdout.write(url(target()))   # 줄바꿈 없이 출력 (Airflow 가 _CMD 출력 끝 줄바꿈을 DB 이름에 포함시킴)
    elif cmd == "create":
        create(target())
    else:
        sys.exit("사용법: python airflow/metadata_db.py [create|url]")
