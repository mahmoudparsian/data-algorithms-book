#!/bin/bash
# Build the book's programs with Maven (pom.xml): Spark 4.3.0, Scala 2.13, Java 17+.
#
#   usage: scripts/build_with_maven.sh [more mvn options...]
#   examples:
#     scripts/build_with_maven.sh                  # compile, run the tests, build the jar
#     scripts/build_with_maven.sh -DskipTests      # without the tests
#
# Output: target/data-algorithms-book.jar and target/lib/*.jar (the jars that are not in Spark)
set -e
cd "$(dirname "$0")/.."
if ! command -v mvn > /dev/null; then
    echo "mvn not found: install Maven 3.9+ (for example: brew install maven)" >&2
    exit 1
fi
mvn -B clean package "$@"
echo
echo "built: target/data-algorithms-book.jar"
echo "run a program with scripts/run_spark.sh or scripts/run_mapreduce.sh, for example:"
echo "  scripts/run_spark.sh org.dataalgorithms.chap03.spark.Top10 data/chap03/cats.txt"
