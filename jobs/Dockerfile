# Spark 3.5.1 on Python 3.11 + Java 17 for the stream job, the batch scheduler and pytest.
# Build context: repository root.
FROM python:3.11.9-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

ENV JAVA_HOME=/opt/java PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TZ=UTC \
    PYTHONPATH=/opt/eventguard PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3

COPY jobs/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Connector jars baked into the image (no downloads at runtime), each checked against
# Maven Central's published SHA-1.
#   Kafka source : spark-sql-kafka-0-10 + token provider + kafka-clients + commons-pool2
#   S3A          : hadoop-aws 3.3.4 (matches pyspark 3.5.1's Hadoop) + AWS SDK bundle
RUN set -eu; \
    JARS="$(python -c 'import os,pyspark;print(os.path.join(os.path.dirname(pyspark.__file__),"jars"))')"; \
    M=https://repo1.maven.org/maven2; \
    for a in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ; do \
        f="$JARS/$(basename "$a")"; \
        curl -fsSL -o "$f" "$M/$a"; \
        echo "$(curl -fsSL "$M/$a.sha1" | cut -c1-40)  $f" | sha1sum -c -; \
    done

RUN useradd --uid 1000 --create-home eventguard
WORKDIR /opt/eventguard
COPY pytest.ini pytest.ini
COPY producer producer
COPY jobs jobs
COPY scheduler scheduler
COPY tests tests
COPY db db

USER eventguard
CMD ["python", "-m", "scheduler.scheduler"]
