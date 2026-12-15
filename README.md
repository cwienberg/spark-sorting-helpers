# Spark Sorting Helpers

[![build status](https://github.com/cwienberg/spark-sorting-helpers/actions/workflows/release.yml/badge.svg)](https://github.com/cwienberg/spark-sorting-helpers/actions/workflows/release.yml) [![codecov](https://codecov.io/gh/cwienberg/spark-sorting-helpers/branch/main/graph/badge.svg?token=IC5NUTYXHI)](https://codecov.io/gh/cwienberg/spark-sorting-helpers) [![Maven Central](https://img.shields.io/maven-central/v/net.gonzberg/spark-sorting-helpers_2.13)](https://central.sonatype.com/artifact/net.gonzberg/spark-sorting-helpers_2.13)

The spark sorting helpers is a library of convenience functions for leveraging the secondary sort functionality of Spark partitioning. Secondary sorting allows an RDD or Dataset to be partitioned by a key while sorting the values, pushing that sort into the underlying shuffle machinery. This provides an efficient way to sort values within a partition if one is already conducting a shuffle operation anyway (e.g. a join or groupBy).

## Project Status
**This library is no longer maintained, and `0.3.0` is its final release.** Since version 3.4, Spark can do most of this itself with Datasets:

| Instead of | Use |
| ---------- | --- |
| `sortedGroupByKey`, `sortedFoldLeftByKey` | `dataset.groupByKey(...).flatMapSortedGroups(sortExprs: _*)(f)` |
| `sortedFoldLeftWithKeyedStartValues`, `mapValuesWithKeyedResource` | `groupedA.cogroupSorted(groupedB)(sortExprsA: _*)(sortExprsB: _*)(f)` |

For example, to fold over sorted values:
```scala
import org.apache.spark.sql.functions.col

val dataset: Dataset[(String, Int)] = ???
dataset.groupByKey(_._1).flatMapSortedGroups(col("_2")) { (key, rows) =>
  Iterator(key -> rows.map(_._2).foldLeft(0)(_ + _))
}
```

With RDDs, use Spark's `repartitionAndSortWithinPartitions` with a composite key.

## Usage
This library uses the extension methods pattern to add methods to RDDs or Datasets of pairs. You can import the implicits with:
```scala
import net.gonzberg.spark.sorting.implicits._
```

You can then call additional functions on certain RDDs or Datasets, e.g.
```scala
val rdd: RDD[(String, Int)] = ???
val groupedRDD: RDD[(String, Iterable[Int])] = rdd.sortedGroupByKey
groupedRDD.foreach { case (_, group) => assert(group.toSeq == group.toSeq.sorted) }
```

## Supported Versions
This library attempts to support Scala `2.11`, `2.12`, and `2.13`. Since there is not a single version of Spark which supports all three of those Scala versions, this library is built against different versions of Spark depending on the Scala version.

| Scala | Spark  |
| ----- | ------ |
| 2.11  | 2.4.8  |
| 2.12  | 3.5.10 |
| 2.13  | 3.5.10 |

Other combinations of versions may also work, but these are the ones for which the tests run automatically.

## Documentation

Scaladocs are available [here](https://cwienberg.github.io/spark-sorting-helpers/).

## Development

This package is built using `sbt`. You can run the tests with `sbt test`. You can lint with `sbt scalafmt`. You can use `+` in front of a directive to cross-build, though you'll need Java 8 to cross-build to Scala 2.11.
