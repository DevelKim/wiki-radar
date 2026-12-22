# wiki-radar Spark 배치 실행 이미지
# - Spark 4.x 는 Java 17 이상 필요 → Temurin 17 JRE 사용
# - PySpark 를 pip 로 설치 (Spark 런타임 포함, 클러스터 없이 local[*] 모드로 실행)
# - PostgreSQL JDBC·Kafka 커넥터 jar 는 첫 실행 때 Maven 에서 받아 ivy 볼륨에 캐시함
FROM eclipse-temurin:17-jre-jammy

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements-spark.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-spark.txt

ENV PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    SPARK_IVY_DIR=/ivy

WORKDIR /app
ENTRYPOINT ["python3"]
