How To Build using Apache's Maven
=================================
Spark 4.3.0, Scala 2.13, Java 17+ ([pom.xml](../../pom.xml)):

    scripts/build_with_maven.sh         # mvn clean package: compile, test, build the jar
    scripts/build_with_maven.sh -DskipTests

Output: `target/data-algorithms-book.jar` and `target/lib/` (the jars that are not in Spark).
See [Running the programs](../running_the_programs.md).

* [Older instructions (Spark 1.x/2.x, archive)](./how_to_build_with_maven.md)


[![Data Algorithms Book](https://raw.githubusercontent.com/mahmoudparsian/data-algorithms-book/master/misc/data_algorithms_image.jpg)](http://shop.oreilly.com/product/0636920033950.do)
