# common.sh: shared by run_spark.sh and run_mapreduce.sh (sourced, not run).
# Finds Spark 4.3.0 and the book's jar built by Maven (target/) or Gradle (dist/).
BOOK_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
if [ ! -d "$SPARK_HOME/jars" ]; then
    echo "SPARK_HOME=$SPARK_HOME: not a Spark installation (set SPARK_HOME)" >&2
    exit 1
fi
if [ -f "$BOOK_HOME/target/data-algorithms-book.jar" ]; then
    APP_JAR="$BOOK_HOME/target/data-algorithms-book.jar"   # mvn package
    LIB_DIR="$BOOK_HOME/target/lib"
elif [ -f "$BOOK_HOME/dist/data_algorithms_book.jar" ]; then
    APP_JAR="$BOOK_HOME/dist/data_algorithms_book.jar"     # ant, or ./gradlew build
    LIB_DIR="$BOOK_HOME/dist/lib"
else
    echo "build the book's jar first: scripts/build_with_maven.sh (or scripts/build_with_ant.sh)" >&2
    exit 1
fi
# jars the programs need that are not part of Spark (cloud9, commons-math)
EXTRA_JARS="$(ls "$LIB_DIR"/*.jar 2>/dev/null | tr '\n' ',' | sed 's/,$//')"
# quiet logging (warnings and errors) for both launchers
LOG4J_OPT="-Dlog4j2.configurationFile=$BOOK_HOME/scripts/log4j2.properties"
