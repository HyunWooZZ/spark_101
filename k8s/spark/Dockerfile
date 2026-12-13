# The lab's Spark image: Spark 4.1.4 with Python, plus Iceberg's Spark runtime
# and AWS bundle (S3FileIO for RustFS) and the PostgreSQL JDBC driver in
# jars/, and pandas and pyarrow for the executors' Python (pandas and Arrow
# UDFs). The Spark Connect server, its executors, and every learner
# SparkApplication run it. scripts/cluster.sh builds it (or pulls it from the
# registry CI pushes it to) and loads it into k3d.
#
# Spark 4.1, not 4.3: Iceberg 1.12 publishes a Spark runtime only up to 4.1
# (iceberg-spark-runtime-4.1_2.13). Move to 4.3 when Iceberg ships one.
#
# The executors' Python is the image's (Ubuntu 22.04's 3.10). A Python UDF is
# pickled by the client and run by the executors, so learner programs use the
# same minor version (.python-version).
#
# BASE is a registry prefix for the base images: CI builds from the
# project's mirror (scripts/mirror-images.sh), ending in a slash.
ARG BASE=
FROM ${BASE}curlimages/curl:8.24.0 AS jars
# curl runs as an unprivileged user that cannot write to a new WORKDIR.
USER root
WORKDIR /jars
RUN curl -sSfLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
 && curl -sSfLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
 && curl -sSfLO https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.14/postgresql-42.7.14.jar

FROM ${BASE}apache/spark:4.1.4
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-pip \
 && pip3 install --no-cache-dir pandas==2.3.3 pyarrow==22.0.0 \
      grpcio==1.76.0 grpcio-status==1.76.0 googleapis-common-protos==1.70.0 zstandard==0.25.0 \
 && apt-get purge -y python3-pip && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*
USER spark
COPY --from=jars /jars/ /opt/spark/jars/
# Spark reads conf/fairscheduler.xml when the scheduler mode is FAIR.
COPY fairscheduler.xml /opt/spark/conf/fairscheduler.xml
