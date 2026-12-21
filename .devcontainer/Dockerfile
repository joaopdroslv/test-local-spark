FROM mcr.microsoft.com/devcontainers/python:3.13

# Java runtime required by Spark
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jdk-headless \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/lib/jvm/java-21-openjdk-$(dpkg --print-architecture) /usr/lib/jvm/java-21
ENV JAVA_HOME=/usr/lib/jvm/java-21

# Copy the uv binary from the official image (faster and cleaner than pip install uv)
COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /uvx /bin/

# Jars that let Spark read and write s3a:// (the RustFS lake). Baked into the image, not
# downloaded by Spark at startup (spark.jars.packages): a job must not need internet to
# start, and the AWS SDK bundle alone is ~650 MB.
# hadoop-aws must match EXACTLY the Hadoop bundled with PySpark (4.2 -> hadoop-client 3.5.0);
# the other two are its runtime dependencies, at the versions its POM declares.
ARG HADOOP_AWS_VERSION=3.5.0
ARG AWS_SDK_BUNDLE_VERSION=2.35.4
ARG ANALYTICS_ACCELERATOR_VERSION=1.3.1
RUN set -e; \
    mkdir -p /opt/spark/extra-jars; cd /opt/spark/extra-jars; \
    maven=https://repo1.maven.org/maven2; \
    for path in \
        "org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
        "software/amazon/awssdk/bundle/${AWS_SDK_BUNDLE_VERSION}/bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
        "software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/${ANALYTICS_ACCELERATOR_VERSION}/analyticsaccelerator-s3-${ANALYTICS_ACCELERATOR_VERSION}.jar"; \
    do \
        jar=$(basename "$path"); \
        curl -fsSL "$maven/$path" -o "$jar"; \
        # integrity check against the checksum Maven Central publishes next to each jar
        echo "$(curl -fsSL "$maven/$path.sha1")  $jar" | sha1sum -c -; \
    done
# JDBC driver of SQLite, the simulated ERP database (TODO 4.4). Its own layer, so changing it
# doesn't download the s3a jars again. No required dependencies (slf4j is optional and Spark
# ships it).
ARG SQLITE_JDBC_VERSION=3.54.1.0
RUN set -e; \
    cd /opt/spark/extra-jars; \
    path="org/xerial/sqlite-jdbc/${SQLITE_JDBC_VERSION}/sqlite-jdbc-${SQLITE_JDBC_VERSION}.jar"; \
    curl -fsSL "https://repo1.maven.org/maven2/$path" -o "$(basename "$path")"; \
    echo "$(curl -fsSL "https://repo1.maven.org/maven2/$path.sha1")  $(basename "$path")" \
        | sha1sum -c -
# Delta Lake, the lake's table format (TODO Step 7). Its own layer too. The artifact is built
# for one Spark minor version (delta-spark_<spark>_<scala>): DELTA_SPARK must be PySpark's
# major.minor (4.2 in uv.lock), and changes with it. Only delta-spark and delta-storage: the
# other dependencies its POM declares (Delta Kernel, the Unity Catalog client) aren't needed
# for tables by path, and Ivy would also add older copies of jars Spark already ships
# (Hadoop 3.4.2 next to Spark's 3.5.0, Parquet 1.16 next to 1.17). Verified in TODO 7.1.
ARG DELTA_VERSION=4.5.0
ARG DELTA_SPARK=4.2
RUN set -e; \
    cd /opt/spark/extra-jars; \
    maven=https://repo1.maven.org/maven2/io/delta; \
    for path in \
        "delta-spark_${DELTA_SPARK}_2.13/${DELTA_VERSION}/delta-spark_${DELTA_SPARK}_2.13-${DELTA_VERSION}.jar" \
        "delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"; \
    do \
        jar=$(basename "$path"); \
        curl -fsSL "$maven/$path" -o "$jar"; \
        echo "$(curl -fsSL "$maven/$path.sha1")  $jar" | sha1sum -c -; \
    done
# Read by sales_pipeline.config (spark.jars accepts globs)
ENV SALES_PIPELINE_SPARK_JARS=/opt/spark/extra-jars/*.jar
