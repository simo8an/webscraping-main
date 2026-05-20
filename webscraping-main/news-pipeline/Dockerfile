# ============================================================
# Base: Official Airflow image with Python 3.11
# Reason: Actively maintained, Python 3.11 supported until 2027,
#         Airflow 2.10.5 is stable and well-documented
# ============================================================
FROM apache/airflow:2.10.5-python3.11

# ============================================================
# Switch to root to install system packages
# ============================================================
USER root

# Install Java 17 (required by Spark 3.5), curl, wget, and build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless \
    curl \
    wget \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# ============================================================
# Install Apache Spark 3.5.x
# Strategy: Download the official binary from Apache mirrors
# Use the hadoop3 build for S3/MinIO compatibility
# ============================================================
ENV SPARK_HOME="/opt/spark"
ENV SPARK_VERSION="3.5.8"
ENV HADOOP_VERSION="3"
ENV JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64"
ENV PATH="${JAVA_HOME}/bin:${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"
ENV PYSPARK_PYTHON="python3"

RUN mkdir -p ${SPARK_HOME} && \
    curl -fSL "https://dlcdn.apache.org/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
    -o /tmp/spark.tgz || \
    curl -fSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
    -o /tmp/spark.tgz && \
    tar xzf /tmp/spark.tgz --directory ${SPARK_HOME} --strip-components=1 && \
    rm /tmp/spark.tgz

# ============================================================
# Add Hadoop AWS JARs for S3/MinIO connectivity
# Spark 3.5.x bundles Hadoop 3.3.x — these JARs enable s3a:// URIs
# ============================================================
ENV HADOOP_AWS_VERSION="3.3.4"
ENV AWS_SDK_VERSION="1.12.262"

RUN curl -fSL "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
    -o ${SPARK_HOME}/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar && \
    curl -fSL "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" \
    -o ${SPARK_HOME}/jars/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar

# ============================================================
# Add PostgreSQL JDBC driver for Spark JDBC writes (Power BI)
# ============================================================
ENV POSTGRES_JDBC_VERSION="42.7.3"
RUN curl -fSL "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
    -o ${SPARK_HOME}/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar

# Discover the py4j version bundled with Spark
RUN PY4J_ZIP=$(ls ${SPARK_HOME}/python/lib/py4j-*-src.zip | head -1) && \
    echo "Found Py4J: ${PY4J_ZIP}"
ENV PYTHONPATH="${SPARK_HOME}/python:${SPARK_HOME}/python/lib/py4j-0.10.9.7-src.zip:${PYTHONPATH}"

# Set correct permissions
RUN chown -R airflow:root ${SPARK_HOME}

# ============================================================
# Switch back to airflow user for pip installs
# (Airflow Docker image enforces this — root pip installs will fail)
# ============================================================
USER airflow

# Copy requirements file
COPY --chown=airflow:root requirements.txt /requirements.txt

# Install Python packages
# CRITICAL: SQLAlchemy must be <2.0 for Airflow 2.10
# Install in a single RUN to minimize layers and avoid conflicts
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /requirements.txt

# Copy project files
COPY --chown=airflow:root . /opt/airflow/project/

# Copy DAGs to Airflow's DAG folder
COPY --chown=airflow:root dags/ /opt/airflow/dags/

# Set working directory
WORKDIR /opt/airflow

# Expose ports
# 8080: Airflow Web UI
# 4040: Spark UI (when job is running)
EXPOSE 8080 4040

# Entrypoint
COPY --chown=airflow:root scripts/entrypoint.sh /entrypoint.sh
USER root
RUN chmod +x /entrypoint.sh
USER airflow
ENTRYPOINT ["/entrypoint.sh"]