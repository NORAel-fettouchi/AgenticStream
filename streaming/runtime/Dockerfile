FROM python:3.11-slim-bookworm

ARG FLINK_VERSION=2.3.1
ARG FLINK_SCALA_VERSION=2.12
ARG KAFKA_CONNECTOR_VERSION=5.1.0-2.3

ENV FLINK_HOME=/opt/flink
ENV PATH="/opt/flink/bin:${PATH}"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p "${FLINK_HOME}" \
    && curl --fail --location --retry 3 --retry-delay 2 \
        "https://downloads.apache.org/flink/flink-${FLINK_VERSION}/flink-${FLINK_VERSION}-bin-scala_${FLINK_SCALA_VERSION}.tgz" \
        --output /tmp/flink.tgz \
    && tar -xzf /tmp/flink.tgz --strip-components=1 -C "${FLINK_HOME}" \
    && rm /tmp/flink.tgz \
    && flink --version

RUN python -m pip install --no-cache-dir --disable-pip-version-check \
        "apache-flink==${FLINK_VERSION}"

RUN curl --fail --location --retry 3 --retry-delay 2 \
        "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
        --output "${FLINK_HOME}/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"

WORKDIR /opt/agenticstream
COPY smoke_job.py /opt/agenticstream/smoke_job.py

CMD ["python", "-u", "/opt/agenticstream/smoke_job.py"]
