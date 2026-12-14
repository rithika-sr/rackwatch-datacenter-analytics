# One runtime image for Airflow and every ETL job. Spark runs in local mode inside it,
# reading and writing the S3 data lake through the s3a connector.
ARG AIRFLOW_VERSION=3.4.1
FROM eclipse-temurin:17-jre AS jre

FROM apache/airflow:${AIRFLOW_VERSION}-python3.11
ARG AIRFLOW_VERSION=3.4.1
ARG SPARK_VERSION=3.5.9
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG POSTGRES_JDBC_VERSION=42.7.8

USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH
RUN mkdir -p /opt/rackwatch/data && chown -R airflow:root /opt/rackwatch

USER airflow
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "pyspark==${SPARK_VERSION}" \
      "faker==40.69.0" \
      "trino==0.341.0" \
      "psycopg[binary]==3.3.10" \
      "boto3==1.44.23"

# s3a connector (hadoop-aws must match Spark's bundled Hadoop) and the Postgres JDBC driver.
RUN set -eux; \
    JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    M=https://repo1.maven.org/maven2; \
    for url in \
      "$M/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
      "$M/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" \
      "$M/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"; \
    do curl -fsSL -o "$JARS/$(basename "$url")" "$url"; done

COPY --chown=airflow:root pyproject.toml README.md /opt/rackwatch/
COPY --chown=airflow:root src /opt/rackwatch/src
RUN pip install --no-cache-dir --no-deps /opt/rackwatch

WORKDIR /opt/rackwatch
