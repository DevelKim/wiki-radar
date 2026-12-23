# wiki-radar Spark 배치 실행 이미지
# - Spark 4.x 는 Java 17 이상 필요 → Temurin 17 JRE 사용
# - PySpark 를 pip 로 설치 (Spark 런타임 포함, 클러스터 없이 local[*] 모드로 실행)
# - PostgreSQL JDBC·Kafka 커넥터 jar 는 첫 실행 때 Maven 에서 받아 ivy 볼륨에 캐시함
# - root 가 아닌 uid 50000(gid 0) 으로 실행 → Airflow 컨테이너(airflow 사용자, uid 50000)와 같은 사용자
#   두 컨테이너가 같은 data/·logs/ 폴더에 쓰므로, 한쪽이 root 로 만든 폴더에 다른 쪽이 못 쓰는 문제 방지
FROM eclipse-temurin:17-jre-jammy

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements-spark.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-spark.txt

# Spark(Hadoop)는 실행 사용자 이름이 있어야 함 → uid 50000 사용자를 만들어 둠
RUN useradd --uid 50000 --gid 0 --create-home --shell /bin/bash spark \
 && mkdir -p /ivy && chown 50000:0 /ivy

ENV PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    SPARK_IVY_DIR=/ivy

WORKDIR /app
USER 50000:0
ENTRYPOINT ["python3"]
