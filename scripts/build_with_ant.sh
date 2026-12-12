#!/bin/bash
# Build the book's programs with Ant (build.xml): Spark 4.3.0, Scala 2.13, Java 17+.
# Apache Ant (not Anthropic) compiles against the jars of your Spark installation (SPARK_HOME, default
# ~/spark-4.3.0) and downloads the Scala compiler and a few jars from Maven Central.
#
#   usage: scripts/build_with_ant.sh [ant targets...]
#   examples:
#     scripts/build_with_ant.sh                    # compile, run the tests, build the jar
#     scripts/build_with_ant.sh build_jar          # without the tests
#     scripts/build_with_ant.sh clean build_jar
#
# Output: dist/data_algorithms_book.jar and dist/lib/*.jar (the jars that are not in Spark)
set -e
cd "$(dirname "$0")/.."
if ! command -v ant > /dev/null; then
    echo "ant not found: install Ant 1.10+ (for example: brew install ant)" >&2
    exit 1
fi
if [ $# -eq 0 ]; then
    set -- test        # "test" builds the jar first, then runs the tests
fi
ant "$@"
echo
echo "built: dist/data_algorithms_book.jar"
echo "run a program with scripts/run_spark.sh or scripts/run_mapreduce.sh, for example:"
echo "  scripts/run_spark.sh org.dataalgorithms.chap03.spark.Top10 data/chap03/cats.txt"
