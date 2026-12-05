#!/bin/bash
# Run a MapReduce (Hadoop) program of the book in Hadoop's local mode:
# no Hadoop installation is needed, Spark 4.3.0 ships the Hadoop 3.5.0 client jars.
#
#   usage: scripts/run_mapreduce.sh <class-name> [program arguments...]
#   example:
#     scripts/run_mapreduce.sh org.dataalgorithms.chapB01.wordcount.mapreduce.WordCountDriver \
#         1 data/chapB01/words.txt /tmp/wordcount_output
#
# Environment: SPARK_HOME (default ~/spark-4.3.0).
# On a Hadoop cluster, use instead: hadoop jar <book-jar> <class-name> [arguments...]
set -e
source "$(dirname "$0")/common.sh"
if [ $# -lt 1 ]; then
    echo "usage: $0 <class-name> [program arguments...]" >&2
    exit 1
fi
CLASS="$1"; shift
java "$LOG4J_OPT" \
    -cp "$APP_JAR:$LIB_DIR/*:$SPARK_HOME/jars/*" "$CLASS" "$@"
