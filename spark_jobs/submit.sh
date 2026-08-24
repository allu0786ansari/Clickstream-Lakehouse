#!/usr/bin/env bash
# Run from the host â€” execs spark-submit inside the spark-master
# container so job code and cluster share the exact same Spark version
# and JAR cache, avoiding version-mismatch errors between host and cluster.
set -euo pipefail

docker exec -it lakehouse-spark-master /opt/spark/bin/spark-submit \\
  --master spark://spark-master:7077 \\
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \\
  --conf spark.jars.ivy=/tmp/.ivy2 \\
  --conf spark.driver.extraPythonPath=/opt/project \\
  --conf spark.executor.extraPythonPath=/opt/project \\
  /opt/project/spark_jobs/stream_ingest.py
