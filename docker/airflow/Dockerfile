# =============================================================================
# Custom Airflow Image — with Spark + PostgreSQL provider
# =============================================================================
FROM apache/airflow:2.10.0

USER root

# Install Java 17 (needed for Spark)
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

# Install Python packages
RUN pip install --no-cache-dir \
    pyspark==3.5.3 \
    psycopg2-binary>=2.9.9 \
    apache-airflow-providers-apache-spark==4.7.2 \
    apache-airflow-providers-postgres==5.10.0 \
    apache-airflow-providers-common-sql==1.12.0 \
    structlog>=24.1.0 \
    pyarrow>=14.0.0
