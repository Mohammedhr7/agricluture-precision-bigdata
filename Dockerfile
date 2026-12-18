# image spark : Spark 3.5.1 + Delta Lake 3.2.0 + S3A (MinIO) + Kafka + JDBC postgres
# les jars sont téléchargés au build (pas besoin d'internet à l'exécution)
FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    SPARK_VERSION=3.5.1 \
    DELTA_VERSION=3.2.0 \
    SPARK_HOME=/opt/spark \
    SPARK_CONF_DIR=/opt/spark-conf \
    JAVA_HOME=/usr/lib/jvm/java-17 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3
ENV PATH=${SPARK_HOME}/bin:${PATH}

# java 17 (lien valable en amd64 et arm64)
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl bash tini openjdk-17-jre-headless procps \
 && ln -sfn /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /usr/lib/jvm/java-17 \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

# libs python (pyspark ~320 Mo : retries pour les connexions lentes)
RUN pip install --no-cache-dir --retries 5 --timeout 120 \
      pyspark==${SPARK_VERSION} \
      delta-spark==${DELTA_VERSION} \
      jupyterlab pandas numpy matplotlib requests pyarrow boto3 \
      psycopg2-binary sqlalchemy

# spark vient du paquet pyspark
RUN ln -s "$(python3 -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')" ${SPARK_HOME}

# connecteurs java : s3a (hadoop 3.3.4), delta, kafka, postgresql
RUN set -e; cd ${SPARK_HOME}/jars; M=https://repo1.maven.org/maven2; \
    for jar in \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar \
      io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
    ; do curl -fsSL -O "$M/$jar"; done

COPY conf/spark-defaults.conf ${SPARK_CONF_DIR}/spark-defaults.conf

WORKDIR /opt/spark-notebooks
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash"]
