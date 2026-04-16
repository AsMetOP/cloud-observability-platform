FROM python:3.11-slim

# Java is required for PySpark
RUN apt-get update && apt-get install -y \
    default-jdk-headless \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Download Kafka connector JARs for Spark
RUN mkdir -p /opt/spark-jars && \
    curl -L -o /opt/spark-jars/spark-sql-kafka-0-10_2.12-3.5.0.jar \
        "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar" && \
    curl -L -o /opt/spark-jars/kafka-clients-3.4.0.jar \
        "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar" && \
    curl -L -o /opt/spark-jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar \
        "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar" && \
    curl -L -o /opt/spark-jars/commons-pool2-2.11.1.jar \
        "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" && \
    curl -L -o /opt/spark-jars/postgresql-42.7.1.jar \
        "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar"

COPY consumer.py .

CMD ["python", "consumer.py"]
