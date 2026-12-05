How To Build using Apache's Ant
===============================
Spark 4.3.0, Scala 2.13, Java 17+ ([build.xml](../../build.xml)). Ant compiles against
the jars of your Spark installation (`SPARK_HOME`, default `~/spark-4.3.0`) and downloads
the Scala 2.13 compiler and two jars from Maven Central:

    scripts/build_with_ant.sh             # ant test: compile, build the jar, run the tests
    scripts/build_with_ant.sh build_jar   # without the tests

Output: `dist/data_algorithms_book.jar` and `dist/lib/` (the jars that are not in Spark).
See [Running the programs](../running_the_programs.md).

* [Older instructions (Spark 1.x/2.x, with lib/; archive)](./how_to_build_with_ant.md)
* [Sample Build by Ant for MacBook (archive)](./sample_ant_build_mac.txt)
* [Sample Build by Ant for Linux (archive)](./sample_ant_build_linux.txt)


[![Data Algorithms Book](https://raw.githubusercontent.com/mahmoudparsian/data-algorithms-book/master/misc/data_algorithms_image.jpg)](http://shop.oreilly.com/product/0636920033950.do)
