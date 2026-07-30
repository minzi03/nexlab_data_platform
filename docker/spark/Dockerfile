# =============================================================================
# Custom Spark Image — Iceberg + S3 + PostgreSQL JDBC
# =============================================================================
FROM apache/spark:3.5.0

USER root

# Download Iceberg Spark runtime JAR
RUN mkdir -p /opt/spark/jars-extra && \
    curl -sL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.4.3/iceberg-spark-runtime-3.5_2.12-1.4.3.jar" \
    -o /opt/spark/jars-extra/iceberg-spark-runtime.jar && \
    curl -sL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.4.3/iceberg-aws-bundle-1.4.3.jar" \
    -o /opt/spark/jars-extra/iceberg-aws-bundle.jar && \
    curl -sL "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" \
    -o /opt/spark/jars-extra/hadoop-aws.jar && \
    curl -sL "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" \
    -o /opt/spark/jars-extra/aws-java-sdk-bundle.jar && \
    curl -sL "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar" \
    -o /opt/spark/jars-extra/postgresql.jar

# Copy JARs to Spark's extra classpath
RUN cp /opt/spark/jars-extra/*.jar /opt/spark/jars/

USER spark
