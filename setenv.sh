#---------------------------------------------------
# This is an example to set environment variables
# for building and running the programs of the
# Data Algorithms book on Spark 4.3.0.
#
#   usage: source setenv.sh
#
# IMPORTANT NOTE: update the directories below to
# your installed directories.
#
# Hadoop is not needed on your computer: the MapReduce
# programs run in Hadoop's local mode with the Hadoop
# jars of Spark (see misc/running_the_programs.md).
#---------------------------------------------------

#-----------------------
# set Java (17 or later)
#-----------------------
# macbook:
# export JAVA_HOME="/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home"
# linux:
# export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
echo "JAVA_HOME=$JAVA_HOME"

#-----------------
# set Spark 4.3.0
#-----------------
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
echo "SPARK_HOME=$SPARK_HOME"

#---------
# set PATH
#---------
export PATH=${SPARK_HOME}/bin:$PATH
if [ -n "$JAVA_HOME" ]; then
    export PATH=${JAVA_HOME}/bin:$PATH
fi
echo "PATH=$PATH"

#----------------------------------------------------------
# build with one of:
#    scripts/build_with_maven.sh
#    scripts/build_with_ant.sh
#    ./gradlew build
# then run programs with scripts/run_spark.sh and
# scripts/run_mapreduce.sh
#----------------------------------------------------------
