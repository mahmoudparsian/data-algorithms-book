#!/bin/bash
# Run a Spark (Java or Scala) program of the book on Spark 4.3.0 in local mode.
#
#   usage: scripts/run_spark.sh <class-name> [program arguments...]
#   example:
#     scripts/run_spark.sh org.dataalgorithms.chap03.spark.Top10 data/chap03/cats.txt
#
# Environment: SPARK_HOME (default ~/spark-4.3.0), MASTER (default local[*]),
#   SPARK_SUBMIT_OPTIONS (more spark-submit options, for example
#   "--conf spark.serializer=org.apache.spark.serializer.KryoSerializer").
# For a cluster, use spark-submit with --master yarn (or spark://...) instead.
set -e
source "$(dirname "$0")/common.sh"
if [ $# -lt 1 ]; then
    echo "usage: $0 <class-name> [program arguments...]" >&2
    exit 1
fi
CLASS="$1"; shift
"$SPARK_HOME/bin/spark-submit" \
    --master "${MASTER:-local[*]}" \
    --class "$CLASS" \
    --driver-java-options "$LOG4J_OPT" \
    ${EXTRA_JARS:+--jars "$EXTRA_JARS"} \
    $SPARK_SUBMIT_OPTIONS \
    "$APP_JAR" "$@"
