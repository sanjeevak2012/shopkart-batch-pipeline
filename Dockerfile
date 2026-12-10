
FROM python:3.11-slim-bookworm

# Install Java 17
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Java configuration
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Install GCS Hadoop Connector for Hadoop 3.x
RUN mkdir -p /opt/spark/jars && \
    curl -fL \
    https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar \
    -o /opt/spark/jars/gcs-connector-hadoop3-latest.jar

ENV SPARK_EXTRA_CLASSPATH=/opt/spark/jars/gcs-connector-hadoop3-latest.jar

CMD ["bash"]
