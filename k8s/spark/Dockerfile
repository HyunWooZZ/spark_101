# The lab's Spark image: Spark 4.1.4 with Python, plus Iceberg's Spark runtime
# and AWS bundle (S3FileIO for RustFS) and the PostgreSQL JDBC driver in
# jars/. The Spark Connect server, its executors, and every learner
# SparkApplication run it. scripts/cluster.sh builds it and loads it into k3d.
#
# Spark 4.1, not 4.3: Iceberg 1.12 publishes a Spark runtime only up to 4.1
# (iceberg-spark-runtime-4.1_2.13). Move to 4.3 when Iceberg ships one.
FROM curlimages/curl:8.24.0 AS jars
WORKDIR /jars
RUN curl -sSfLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
 && curl -sSfLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
 && curl -sSfLO https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.14/postgresql-42.7.14.jar

FROM apache/spark:4.1.4
COPY --from=jars /jars/ /opt/spark/jars/
