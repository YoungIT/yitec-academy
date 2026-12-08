# Spark 3.5.6 + Java 17 + Python 3.11 (đúng phiên bản trong mục 7 của tài liệu yêu cầu).
# Một image dùng chung cho master, worker và driver => Python driver/executor luôn cùng phiên bản.
FROM python:3.11-slim-bookworm

ARG SPARK_VERSION=3.5.6
ARG MAVEN=https://repo1.maven.org/maven2

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir pyspark==${SPARK_VERSION} -r /tmp/requirements.txt

ENV JAVA_HOME=/opt/java \
    SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    SPARK_CONF_DIR=/opt/spark-conf \
    PYSPARK_PYTHON=python3 \
    PYTHONPATH=/opt/spark-apps \
    PYTHONUNBUFFERED=1
ENV PATH=$SPARK_HOME/bin:$PATH

# Kafka connector cài sẵn vào classpath (không cần --packages lúc chạy).
# Phiên bản phụ thuộc lấy từ pom của spark-sql-kafka-0-10_2.12:3.5.6.
RUN cd $SPARK_HOME/jars \
 && curl -fsSLO $MAVEN/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
 && curl -fsSLO $MAVEN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
 && curl -fsSLO $MAVEN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO $MAVEN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

RUN mkdir -p /opt/spark-conf /opt/spark-apps /opt/data /tmp/spark-events
WORKDIR /opt/spark-apps
