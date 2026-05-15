FROM apache/airflow:2.9.1-python3.8

USER root

# Install Java JRE (required for spark-submit) and procps (required for ps command)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
        wget \
    && rm -rf /var/lib/apt/lists/*

# Install Spark
RUN wget -q https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz \
    && tar -xzf spark-3.5.1-bin-hadoop3.tgz \
    && mv spark-3.5.1-bin-hadoop3 /opt/spark \
    && rm spark-3.5.1-bin-hadoop3.tgz

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_HOME=/opt/spark
ENV PATH="/home/airflow/.local/bin:${JAVA_HOME}/bin:${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

USER airflow

# Install Python dependencies at build time so spark-submit is available on PATH
RUN pip install --no-cache-dir \
        confluent-kafka==2.3.0 \
        beautifulsoup4==4.12.2 \
        requests==2.31.0 \
        psycopg2-binary==2.9.9 \
        minio==7.2.0 \
        pyspark==3.5.1 \
        langdetect==1.0.9 \
        python-dotenv==1.0.0
