# syntax=docker/dockerfile:1
#
# Three images from one file, so that every process that runs Spark code uses
# byte-identical Spark, Java, Python minor version and connector jars:
#   spark    master, worker, streaming driver, producer, metrics exporter
#   dev      spark + test and lint tools
#   airflow  Airflow + a copy of the same Spark and Java (runs batch drivers)
#
# Version pairing (see docs/decisions/0002-version-matrix.md):
#   Spark 4.1.4 / Scala 2.13 / Java 17 / Python 3.10
#   Delta Lake 4.3.1 (artifact built for Spark 4.1)
#   Hadoop S3A 3.4.2 (the version Spark 4.1.4 ships) + AWS SDK 2.29.52
#   kafka-clients 3.9.1 (the version Spark 4.1.4 is built against)

FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu AS spark

USER root

# Each jar is pinned by checksum; the build fails if Maven serves anything else.
# --- Delta Lake
ADD --chmod=644 --checksum=sha256:ebf35a4383f0a653c3ee3c7882c0edcac2f846be31ac61af4b96ccfaaf36c171 https://repo1.maven.org/maven2/io/delta/delta-spark_4.1_2.13/4.3.1/delta-spark_4.1_2.13-4.3.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:577c12c7e371be4c041714fb48e88ad86e3c3512beea2bdaffbe7a4debf79718 https://repo1.maven.org/maven2/io/delta/delta-storage/4.3.1/delta-storage-4.3.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:b081b818d6f5686c7d6406588af72c9f8baf6765a41ada8197364aef90a260e8 https://repo1.maven.org/maven2/io/delta/delta-kernel-api/4.3.1/delta-kernel-api-4.3.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:27471cca7dd7a36289af2c8d52d2babb37e9e5a13cdaaea76730120f4c72e62f https://repo1.maven.org/maven2/io/delta/delta-kernel-defaults/4.3.1/delta-kernel-defaults-4.3.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:a288342b7e53da34a608a1a227c8109aa4681fcb582da499ed19347f2193362b https://repo1.maven.org/maven2/io/delta/delta-kernel-unitycatalog/4.3.1/delta-kernel-unitycatalog-4.3.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:9de6812122b411e74ee06c831dac5ccd5f87d69002c29170a37a8bce5e503615 https://repo1.maven.org/maven2/io/unitycatalog/unitycatalog-client/0.5.0/unitycatalog-client-0.5.0.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:baca7b2928afe2a1b1789b423ab817d5d4165218999a10ebeab4a8712683beb5 https://repo1.maven.org/maven2/io/unitycatalog/unitycatalog-hadoop/0.5.0/unitycatalog-hadoop-0.5.0.jar /opt/spark/jars/
# --- S3A access to MinIO
ADD --chmod=644 --checksum=sha256:d2d24e6b715b5656b9d238bf13b6682a07e2004dd36aad74a73aeb854319f4d9 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:62638f33045690c6bc5e496b54b0b2e89a9ad38cbedacdf6e017fea6bc85f55c https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:11029552e37408e41e689b20150f4b372e0b4f232de321ccafd0fcf443cdfb5a https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.2.1/analyticsaccelerator-s3-1.2.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:95decbc5d088b40e85f58d7726b8c8f4e3be6312a0f2660c2d714a23cee80279 https://repo1.maven.org/maven2/org/wildfly/openssl/wildfly-openssl/2.1.4.Final/wildfly-openssl-2.1.4.Final.jar /opt/spark/jars/
# --- Atomic streaming checkpoints on object storage
ADD --chmod=644 --checksum=sha256:e5a5ff9c652559af5515c9ef7ea6d71c441bd58eb410387d78c5bb97f870d401 https://repo1.maven.org/maven2/org/apache/spark/spark-hadoop-cloud_2.13/4.1.4/spark-hadoop-cloud_2.13-4.1.4.jar /opt/spark/jars/
# --- Kafka source and sink
ADD --chmod=644 --checksum=sha256:94f9514f64b319aa31c3b2061bf2fb75700f82e14845fda71337a13696855710 https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.4/spark-sql-kafka-0-10_2.13-4.1.4.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:b641257bf720279865206a9cd8d69691c8004bc18e653829c6e1aa1d748c6716 https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.4/spark-token-provider-kafka-0-10_2.13-4.1.4.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9 https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:5273c8bc8c0dca2211175c0d27efbd7228efae99689aac001a8e1ef8e872e9ef https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar /opt/spark/jars/

# --- Safe commits from several drivers (docs/decisions/0004-concurrent-commits.md)
COPY infrastructure/delta-logstore /tmp/delta-logstore
RUN cd /tmp/delta-logstore \
    && javac -cp "/opt/spark/jars/*" -d classes S3ConditionalWriteLogStore.java \
    && jar cf /opt/spark/jars/lakehouse-delta-logstore.jar -C classes . \
    && rm -r /tmp/delta-logstore

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt
# Delta's Python API. Without dependencies, because PySpark comes with the image,
# and next to PySpark, so that the Airflow image below receives it too.
RUN pip3 install --no-cache-dir --no-deps --target /opt/spark/python delta-spark==4.3.1

COPY config/spark/spark-defaults.conf config/spark/log4j2.properties config/spark/metrics.properties /opt/spark/conf/

ENV PATH="/opt/spark/bin:${PATH}" \
    PYTHONPATH="/opt/lakehouse/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip" \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1
WORKDIR /opt/lakehouse
USER spark


FROM spark AS dev
USER root
COPY requirements-dev.txt /tmp/requirements-dev.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-dev.txt
USER spark


FROM apache/airflow:3.3.2-python3.10 AS airflow
USER root
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:/opt/java/openjdk/bin:${PATH}" \
    PYTHONPATH="/opt/lakehouse/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip" \
    PYSPARK_PYTHON=python3
USER airflow
