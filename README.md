[Data Algorithms Book](http://shop.oreilly.com/product/0636920033950.do)
======================
[![tests](https://github.com/mahmoudparsian/data-algorithms-book/actions/workflows/tests.yml/badge.svg)](https://github.com/mahmoudparsian/data-algorithms-book/actions/workflows/tests.yml)
![Spark 4.3.0](https://img.shields.io/badge/Spark-4.3.0-E25A1C)
![Scala 2.13](https://img.shields.io/badge/Scala-2.13-DC322F)
![Java 17+](https://img.shields.io/badge/Java-17%2B-007396)

* Author: Mahmoud Parsian (mahmoud.parsian@yahoo.com)
* Title: [Data Algorithms: Recipes for Scaling up with Hadoop and Spark](http://shop.oreilly.com/product/0636920033950.do) 
* This GitHub repository will host all source code and scripts for [Data Algorithms Book](http://shop.oreilly.com/product/0636920033950.do).
* Publisher: [O'Reilly Media](http://shop.oreilly.com/product/0636920033950.do)
* Published date: July 2015

Git Repository
==============
The book's codebase can also be downloaded from the git repository at:
````
git clone https://github.com/mahmoudparsian/data-algorithms-book.git
````

[2nd Edition: Data Algorithms with Spark (O'Reilly, 2022)](https://github.com/mahmoudparsian/data-algorithms-with-spark)
===========================================
The second edition (PySpark) has its own repository:
[data-algorithms-with-spark](https://github.com/mahmoudparsian/data-algorithms-with-spark).

[Runs on Spark 4.3.0](./misc/running_the_programs.md)
=========================
All programs (Java, Scala, MapReduce and PySpark) build with Maven, Gradle or Ant
and run on **Spark 4.3.0** (Scala 2.13, Java 17+); CI runs every program on Java 17
and 21. MapReduce programs run in Hadoop's local mode: no Hadoop installation is needed.
See [Running the programs](./misc/running_the_programs.md) for the requirements, the
builds, and the changes since the book.

Quick start (Java 17+, [Spark 4.3.0](https://spark.apache.org/downloads.html) in `~/spark-4.3.0` or `SPARK_HOME`):
````
git clone https://github.com/mahmoudparsian/data-algorithms-book.git
cd data-algorithms-book
scripts/build_with_maven.sh          # or: scripts/build_with_ant.sh, ./gradlew build
scripts/run_spark.sh org.dataalgorithms.chap03.spark.Top10 data/chap03/cats.txt
````
Output (Spark's log messages are on stderr):
````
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
````


[Production Version is Available NOW!](http://shop.oreilly.com/product/0636920033950.do)
======================================

[![Data Algorithms Book](./misc/da_book3.jpeg)](http://shop.oreilly.com/product/0636920033950.do)

[Java 8's LAMBDA Expressions to Spark...](./misc/jdk8_and_lambda.md)
================================================

[Scala Spark Solutions](./src/main/scala/org/dataalgorithms)
============================================================

[How To Build using Apache's Ant](./misc/ant/README.md)
===============================

[How To Build using Apache's Maven](./misc/maven/README.md)
===================================

[Machine Learning Algorithms using Spark](./src/main/java/org/dataalgorithms/machinelearning)
=========================================

[Spark for Cancer Outlier Profile Analysis](http://hadoopsummit.uservoice.com/forums/344955-data-science-analytics-and-spark/suggestions/11664381-spark-solution-for-cancer-outlier-profile-analysis)
====================================================
 
[Webinars and Presentations on Data Algorithms](./misc/webinars.md)
=================================================================

[Introduction to MapReduce](https://github.com/mahmoudparsian/data-algorithms-book/tree/master/src/main/java/org/dataalgorithms/chapB09/charcount)
===========================
 
[Bonus Chapters](./misc/bonus-chapters.md)
================
 
[Author Book Signing](./misc/book-signing.md)
=====================


<!---
your comment goes here
and here

Work in Progress...
===================
Please note that this is a work in progress...
![Data Algorithms Book Work In Progress](./misc/work_in_progress2.jpeg)
--> 


[How To Run Spark/Hadoop Programs](./misc/run_spark/README.md)
==================================


[Submit a Spark Job from Java Code](./misc/how-to-submit-spark-job-from-java-code.md)
===========================================


How To Run Python Programs
==========================
To run python programs just call them with `spark-submit` together with the arguments to the program, for example:
`spark-submit src/python/chap01/SparkSecondarySort.py "local[*]" resource/time_series.txt`

[My favorite quotes...](./misc/favorite_quotes/README.md)
=========================================================

 
Questions/Comments
==================
* [View Mahmoud Parsian's profile on LinkedIn](http://www.linkedin.com/in/mahmoudparsian)
* Please send me an email: <mahmoud.parsian@yahoo.com>
* [Twitter: @mahmoudparsian](http://twitter.com/mahmoudparsian) 

Thank you!
````
best regards,
Mahmoud Parsian
````

[![Data Algorithms Book](./misc/large-image.jpg)](http://shop.oreilly.com/product/0636920033950.do)
