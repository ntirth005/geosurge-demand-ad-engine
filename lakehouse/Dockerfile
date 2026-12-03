FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu

USER root

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    IVY_CACHE_DIR=/opt/spark/.ivy2

WORKDIR /app

# Pre-cache exact pinned Iceberg 1.12.0 + Spark 4.1.4 Kafka + Hadoop S3A jars (Guardrail #6)
RUN mkdir -p "${IVY_CACHE_DIR}" \
    && JAVA_TOOL_OPTIONS="-Dsun.net.client.defaultConnectTimeout=15000 -Dsun.net.client.defaultReadTimeout=30000" \
       /opt/spark/bin/spark-submit \
      --conf "spark.jars.ivy=${IVY_CACHE_DIR}" \
      --packages "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,org.apache.hadoop:hadoop-aws:3.4.1" \
      --class org.apache.spark.examples.SparkPi \
      "$(ls /opt/spark/examples/jars/spark-examples*.jar | head -n1)" 1 \
    && find "${IVY_CACHE_DIR}/jars" -name "*.jar" -exec cp -n {} /opt/spark/jars/ \; \
    && rm -rf "${IVY_CACHE_DIR}"

# Install Python client needed by Stage 2 ClickHouse hot-path & sync jobs
RUN pip3 install --no-cache-dir \
    "clickhouse-connect>=0.8.0,<1.0.0"

COPY shared/ /app/shared/
COPY infra/iceberg/ /app/infra/iceberg/
COPY lakehouse/ /app/lakehouse/

RUN mkdir -p /var/lib/spark-checkpoints \
    && chown -R spark:spark /app /var/lib/spark-checkpoints

USER spark
