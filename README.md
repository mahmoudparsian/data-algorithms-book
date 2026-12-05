<img src="misc/da_book3.jpeg" alt="Data Algorithms book cover" align="right" width="190">

# Data Algorithms: Recipes for Scaling Up with Hadoop and Spark

[![tests](https://github.com/mahmoudparsian/data-algorithms-book/actions/workflows/tests.yml/badge.svg)](https://github.com/mahmoudparsian/data-algorithms-book/actions/workflows/tests.yml)
![Spark 4.3.0](https://img.shields.io/badge/Spark-4.3.0-E25A1C?logo=apachespark&logoColor=white)
![Scala 2.13](https://img.shields.io/badge/Scala-2.13-DC322F?logo=scala&logoColor=white)
![Java 17+](https://img.shields.io/badge/Java-17%2B-007396?logo=openjdk&logoColor=white)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

Source code for the book **[Data Algorithms](http://shop.oreilly.com/product/0636920033950.do)** by
[Mahmoud Parsian](http://www.linkedin.com/in/mahmoudparsian) (O'Reilly Media, July 2015):
distributed algorithms for data analysis, bioinformatics and machine learning,
each implemented with **Spark** (Java, Java 8 lambdas, Scala) and **MapReduce/Hadoop**.

All programs build with Maven, Gradle or Ant and **run on Spark 4.3.0**; every program
is run in CI on Java 17 and 21.

> **2nd edition:** [*Data Algorithms with Spark*](https://github.com/mahmoudparsian/data-algorithms-with-spark)
> (O'Reilly, 2022) covers the same ideas with PySpark.

## Contents

- [Quick start](#quick-start)
- [Requirements](#requirements)
- [Building](#building)
- [Running the programs](#running-the-programs)
- [Chapters](#chapters)
- [Repository layout](#repository-layout)
- [What's new (Spark 4.3.0)](#whats-new-spark-430)
- [More resources](#more-resources)
- [Author](#author)

## Quick start

With Java 17+ and [Spark 4.3.0](https://spark.apache.org/downloads.html) in `~/spark-4.3.0`
(or set `SPARK_HOME`):

```bash
git clone https://github.com/mahmoudparsian/data-algorithms-book.git
cd data-algorithms-book
scripts/build_with_maven.sh            # or: scripts/build_with_ant.sh, ./gradlew build
scripts/run_spark.sh org.dataalgorithms.chap03.spark.Top10 data/chap03/cats.txt
```

The last lines of the output are the top 10 cats by weight (two cats share the weight 1000):

```
1000--cat100
1000--cat200
```

<details>
<summary>Full output</summary>

```
args[0]: <input-path>=data/chap03/cats.txt
key=cat1	 value= 12
key=cat2	 value= 13
key=cat3	 value= 14
key=cat4	 value= 15
key=cat5	 value= 10
key=cat100	 value= 1000
key=cat200	 value= 1000
key=cat300	 value= 20
key=cat8	 value= 30
key=cat9	 value= 31
key=cat10	 value= 40
key=cat11	 value= 1
12--cat1
13--cat2
14--cat3
15--cat4
20--cat300
30--cat8
31--cat9
40--cat10
1000--cat100
1000--cat200
```

</details>

## Requirements

| Software | Version | Notes |
|----------|---------|-------|
| Java | 17 or 21 | required by Spark 4.3.0 |
| Spark | 4.3.0 | [download](https://spark.apache.org/downloads.html), or `pip install -r requirements.txt` |
| Build tool | Maven 3.9+, Gradle 8.14.3 (wrapper included), or Ant 1.10+ | any one of them |
| Hadoop | not needed | MapReduce programs run in Hadoop's local mode with Spark's Hadoop 3.5.0 jars |
| Python | 3.11+ | only for `tools/run_programs.py` and the PySpark program |

## Building

| Build | Command | Output |
|-------|---------|--------|
| Maven | `scripts/build_with_maven.sh` | `target/data-algorithms-book.jar` |
| Ant | `scripts/build_with_ant.sh` | `dist/data_algorithms_book.jar` |
| Gradle | `./gradlew build` | `build/libs/data-algorithms-book.jar` (and `dist/`) |

All three compile the same Java and Scala sources (Scala 2.13.18, Java 17 bytecode).
Details: [Maven](misc/maven/README.md) · [Ant](misc/ant/README.md) ·
[Running the programs](misc/running_the_programs.md).

## Running the programs

```bash
# Spark programs (Java and Scala), local mode
scripts/run_spark.sh <class-name> [arguments...]

# MapReduce programs, Hadoop local mode (no Hadoop installation needed)
scripts/run_mapreduce.sh <class-name> [arguments...]

# every program with sample inputs (about 10 minutes)
python3 tools/run_programs.py
python3 tools/run_programs.py chap14        # only the programs of chapter 14
```

The arguments of all 177 programs, with sample inputs from [`data/`](data/README.md),
are listed in [`tools/programs.json`](tools/programs.json).
On a cluster, use `spark-submit --master yarn` or `hadoop jar` with the same jar
([examples](misc/run_spark/README.md)).

## Chapters

| # | Chapter | Programs (Java · Scala · Python) |
|--:|---------|----------------------------------|
| 1 | Secondary Sort: Introduction | [Java](src/main/java/org/dataalgorithms/chap01/) (7) · [Scala](src/main/scala/org/dataalgorithms/chap01/) (1) · [Python](src/python/chap01/) (1) |
| 2 | Secondary Sort: A Detailed Example | [Java](src/main/java/org/dataalgorithms/chap02/) (1) |
| 3 | Top 10 List | [Java](src/main/java/org/dataalgorithms/chap03/) (9) · [Scala](src/main/scala/org/dataalgorithms/chap03/) (2) |
| 4 | Left Outer Join | [Java](src/main/java/org/dataalgorithms/chap04/) (4) · [Scala](src/main/scala/org/dataalgorithms/chap04/) (3) |
| 5 | Order Inversion | [Java](src/main/java/org/dataalgorithms/chap05/) (3) · [Scala](src/main/scala/org/dataalgorithms/chap05/) (2) |
| 6 | Moving Average | [Java](src/main/java/org/dataalgorithms/chap06/) (3) · [Scala](src/main/scala/org/dataalgorithms/chap06/) (2) |
| 7 | Market Basket Analysis | [Java](src/main/java/org/dataalgorithms/chap07/) (3) · [Scala](src/main/scala/org/dataalgorithms/chap07/) (1) |
| 8 | Common Friends | [Java](src/main/java/org/dataalgorithms/chap08/) (4) · [Scala](src/main/scala/org/dataalgorithms/chap08/) (1) |
| 9 | Recommendation Engines Using MapReduce | [Java](src/main/java/org/dataalgorithms/chap09/) (1) · [Scala](src/main/scala/org/dataalgorithms/chap09/) (1) |
| 10 | Content-Based Recommendation: Movies | [Java](src/main/java/org/dataalgorithms/chap10/) (2) · [Scala](src/main/scala/org/dataalgorithms/chap10/) (1) |
| 11 | Smarter Email Marketing with the Markov Model | [Java](src/main/java/org/dataalgorithms/chap11/) (7) · [Scala](src/main/scala/org/dataalgorithms/chap11/) (1) |
| 12 | K-Means Clustering | [Scala](src/main/scala/org/dataalgorithms/chap12/) (1) |
| 13 | k-Nearest Neighbors | [Java](src/main/java/org/dataalgorithms/chap13/) (3) · [Scala](src/main/scala/org/dataalgorithms/chap13/) (1) |
| 14 | Naive Bayes | [Java](src/main/java/org/dataalgorithms/chap14/) (4) · [Scala](src/main/scala/org/dataalgorithms/chap14/) (2) |
| 15 | Sentiment Analysis | — |
| 16 | Finding, Counting, and Listing All Triangles in Large Graphs | [Java](src/main/java/org/dataalgorithms/chap16/) (3) · [Scala](src/main/scala/org/dataalgorithms/chap16/) (1) |
| 17 | K-mer Counting | [Java](src/main/java/org/dataalgorithms/chap17/) (4) · [Scala](src/main/scala/org/dataalgorithms/chap17/) (1) |
| 18 | DNA Sequencing | — |
| 19 | Cox Regression | — |
| 20 | Cochran-Armitage Test for Trend | — |
| 21 | Allelic Frequency | — |
| 22 | The T-Test | [Java](src/main/java/org/dataalgorithms/chap22/) (2) · [Scala](src/main/scala/org/dataalgorithms/chap22/) (1) |
| 23 | Pearson Correlation | [Java](src/main/java/org/dataalgorithms/chap23/) (4) · [Scala](src/main/scala/org/dataalgorithms/chap23/) (1) |
| 24 | DNA Base Count | [Java](src/main/java/org/dataalgorithms/chap24/) (5) · [Scala](src/main/scala/org/dataalgorithms/chap24/) (4) |
| 25 | RNA Sequencing | — |
| 26 | Gene Aggregation | [Java](src/main/java/org/dataalgorithms/chap26/) (2) · [Scala](src/main/scala/org/dataalgorithms/chap26/) (2) |
| 27 | Linear Regression | — |
| 28 | MapReduce and Monoids | [Java](src/main/java/org/dataalgorithms/chap28/) (3) · [Scala](src/main/scala/org/dataalgorithms/chap28/) (2) |
| 29 | The Small Files Problem | [Java](src/main/java/org/dataalgorithms/chap29/) (3) |
| 30 | Huge Cache for MapReduce | — |
| 31 | The Bloom Filter | — |

Chapters marked "—" have no source code in this repository.

**Bonus chapters** ([about them](misc/bonus-chapters.md)):

| # | Bonus chapter | Programs |
|--:|---------------|----------|
| B01 | [Word Count](src/main/java/org/dataalgorithms/chapB01/wordcount/) | Java (3) |
| B02 | [Sorted Word Count](src/main/java/org/dataalgorithms/chapB02/sortedwordcount/) | Java (2) |
| B03 | [Per-Key Average](src/main/java/org/dataalgorithms/chapB03/perkeyaverage/) | Java (2) |
| B04 | [Rank Product](src/main/java/org/dataalgorithms/chapB04/rankproduct/) | Java (4) |
| B05 | [Anagram Finder](src/main/java/org/dataalgorithms/chapB05/anagram/) | Java (7) |
| B06 | [Outlier Detection](src/main/java/org/dataalgorithms/chapB06/outlierdetection/) | Java (2) |
| B07 | [SQL on Spark](src/main/java/org/dataalgorithms/chapB07/sql/) | Java (2) |
| B08 | [Log Query](src/main/java/org/dataalgorithms/chapB08/logquery/) | Java (2) |
| B09 | [Character Count](src/main/java/org/dataalgorithms/chapB09/charcount/) | Java (6) |
| B10 | [Friend Recommendation](src/main/java/org/dataalgorithms/chapB10/friendrecommendation/) | Java (3) |
| B11 | [Cartesian Product](src/main/java/org/dataalgorithms/chapB11/cartesian/) | Java (1) |
| B12 | [Document Word Count](src/main/java/org/dataalgorithms/chapB12/docwordcount/) | Java (3) |
| B13 | [Submitting Spark Jobs from Java](src/main/java/org/dataalgorithms/chapB13/client/) | Java (4) |
| B14 | [Min and Max](src/main/java/org/dataalgorithms/chapB14/minmax/) | Java (3) |

**Machine learning with Spark MLlib:** [K-means, linear and logistic regression, Naive Bayes](src/main/java/org/dataalgorithms/machinelearning/) (21 programs).

## Repository layout

| Path | Contents |
|------|----------|
| [`src/main/java/org/dataalgorithms/`](src/main/java/org/dataalgorithms/) | Java programs (`spark`, `sparkwithlambda`, `mapreduce` packages per chapter) |
| [`src/main/scala/org/dataalgorithms/`](src/main/scala/org/dataalgorithms/) | Scala programs |
| [`src/python/`](src/python/) | PySpark program |
| [`data/`](data/README.md) | sample inputs |
| [`scripts/`](scripts/) | build scripts and program launchers |
| [`tools/`](tools/) | `run_programs.py` and the program list `programs.json` |
| [`misc/`](misc/) | documentation, webinars, figures |
| `pom.xml`, `build.gradle`, `build.xml` | Maven, Gradle and Ant builds |

## What's new (Spark 4.3.0)

The code was refreshed in 2026 for Spark 4.3.0, Scala 2.13 and Java 17+:
three builds (the old `lib/` jars are gone), launchers that run every program on
a laptop, sample inputs for every program, CI on Java 17 and 21, and fixes for
bugs and APIs removed from Spark. The program code changed only where needed; see
the [list of changes](misc/running_the_programs.md#changes-since-the-book-spark-430-refresh-2026).

Thanks to [@willy-b](https://github.com/willy-b) for the typo and link fixes,
the chapter 3 Top-10 fix and the Gradle build (PR #43), and to all contributors.

## More resources

- [Java 8 lambda expressions with Spark](misc/jdk8_and_lambda.md)
- [Scala Spark solutions](src/main/scala/org/dataalgorithms)
- [Introduction to MapReduce](src/main/java/org/dataalgorithms/chapB09/charcount)
- [Submit a Spark job from Java code](misc/how-to-submit-spark-job-from-java-code.md)
- [Spark for cancer outlier profile analysis](http://hadoopsummit.uservoice.com/forums/344955-data-science-analytics-and-spark/suggestions/11664381-spark-solution-for-cancer-outlier-profile-analysis)
- [Webinars and presentations](misc/webinars.md)
- [Author book signing](misc/book-signing.md)
- [My favorite quotes](misc/favorite_quotes/README.md)

## Author

**Mahmoud Parsian**

- [LinkedIn](http://www.linkedin.com/in/mahmoudparsian) · [Twitter: @mahmoudparsian](http://twitter.com/mahmoudparsian)
- Email: mahmoud.parsian@yahoo.com

Questions and comments are welcome: please open an
[issue](https://github.com/mahmoudparsian/data-algorithms-book/issues).

---

Licensed under the [Apache License 2.0](LICENSE).

[![Data Algorithms Book](misc/large-image.jpg)](http://shop.oreilly.com/product/0636920033950.do)
