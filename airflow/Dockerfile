# wiki-radar Airflow 이미지: 공식 Airflow 3.4.1 + Java 17 + PySpark (Spark 작업을 같은 컨테이너에서 local 모드로 실행)
# - 공식 이미지(Debian 13 기반 hardened)에 apt 로 Java 를 넣는 대신 Temurin 이미지의 JRE 를 복사
# - PySpark 버전은 spark/requirements.txt 와 같게 유지
FROM eclipse-temurin:17-jre-jammy AS jre

FROM apache/airflow:3.4.1-python3.12

USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
# Spark 패키지(JDBC jar) 캐시 폴더. 볼륨으로 마운트될 때 airflow 사용자 소유로 시작하도록 미리 만듦
RUN mkdir -p /ivy && chown -R airflow:0 /ivy
ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}" \
    PYTHONUNBUFFERED=1

USER airflow
COPY requirements.txt /tmp/requirements-airflow.txt
# apache-airflow 를 같은 버전으로 함께 지정 → pyspark 설치 중 Airflow 가 바뀌지 않도록 고정
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt
