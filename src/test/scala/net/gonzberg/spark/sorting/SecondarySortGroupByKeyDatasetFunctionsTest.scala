package net.gonzberg.spark.sorting

import SecondarySortGroupByKeyDatasetFunctions.datasetToSecondarySortGroupByKeyDatasetFunctions
import org.apache.spark.SparkException
import org.apache.spark.sql.Dataset
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.Queue
import scala.util.Random

case class DatasetTestWrapper[T](value: T)

class SecondarySortGroupByKeyDatasetFunctionsTest extends AnyFunSuite with Matchers with SparkTestingMixin {

  import spark.implicits._

  def rand: Random = new Random(47)

  test("creates expected, sorted groups") {
    val input = for {
      key <- Seq(1, 10, 100)
      value <- 0.until(100)
    } yield (key, DatasetTestWrapper(value * key))
    val dataset = rand.shuffle(input).toDS()
    val actual = dataset.sortedGroupByKey(dataset.col("_2.value")).collect().toMap
    assert(actual.size == 3)
    assert(actual.keys.toSet == Set(1, 10, 100))
    actual.values.foreach(v => assert(v.size == 100))
    actual.foreach { case (k, values) =>
      values.zip(0.until(100)).foreach { case (a, b) => assert(a.value == b * k) }
    }
  }

  test("creates expected, sorted groups with a number of partitions") {
    val input = for {
      key <- Seq(1, 10, 100)
      value <- 0.until(100)
    } yield (key, DatasetTestWrapper(value * key))
    val dataset = rand.shuffle(input).toDS()
    val actualDataset = dataset.sortedGroupByKey(7, dataset.col("_2.value")).cache()
    val actual = actualDataset.collect().toMap
    assert(actual.size == 3)
    assert(actual.keys.toSet == Set(1, 10, 100))
    actual.values.foreach(v => assert(v.size == 100))
    actual.foreach { case (k, values) =>
      values.zip(0.until(100)).foreach { case (a, b) => assert(a.value == b * k) }
    }
    assert(actualDataset.rdd.getNumPartitions == 7)
    actualDataset.unpersist()
  }

  test("sortedFoldLeftByKey applies fold as expected") {
    val input =
      Seq(("key1", DatasetTestWrapper(1)), ("key1", DatasetTestWrapper(2)), ("key1", DatasetTestWrapper(3)), ("key2", DatasetTestWrapper(4)), ("key2", DatasetTestWrapper(5)))
    val dataset = rand.shuffle(input).toDS()
    val actual = dataset
      .sortedFoldLeftByKey(
        Queue.empty[DatasetTestWrapper[Int]],
        (q: Queue[DatasetTestWrapper[Int]], v: DatasetTestWrapper[Int]) => q.enqueue(v),
        dataset.col("_2.value")
      )
      .map { case (key, queue) => (key, queue.map(_.value)) }
      .collect()
      .toMap
    val expected = Map("key1" -> Queue(1, 2, 3), "key2" -> Queue(4, 5))
    assert(expected == actual)
  }

  test(
    "sortedFoldLeftByKey with a number of partitions applies fold as expected"
  ) {
    val input =
      Seq(("key1", 1), ("key1", 2), ("key1", 3), ("key2", 4), ("key2", 5))
    val dataset = rand.shuffle(input).toDS()
    val actualDataset = dataset
      .sortedFoldLeftByKey(
        Queue.empty[Int],
        (q: Queue[Int], v: Int) => q.enqueue(v),
        7,
        dataset.col("_2")
      )
      .cache()
    val actual = actualDataset.collect().toMap
    val expected = Map("key1" -> Queue(1, 2, 3), "key2" -> Queue(4, 5))
    assert(expected == actual)
    assert(actualDataset.rdd.getNumPartitions == 7)
    actualDataset.unpersist(false)
  }

  test("sortedFoldLeftByKey with startingValues DS with startingValues RDD applies join and fold as expected") {
    val input =
      Seq(("key1", 1), ("key1", 2), ("key1", 3), ("key2", 4), ("key2", 5))
    val startingValues = Seq(("key1", Queue(-1)), ("key2", Queue(-2)))
    val dataset = rand.shuffle(input).toDS()
    val startingValuesDS: Dataset[(String, Queue[Int])] = startingValues.toDS()
    val actual = dataset
      .sortedFoldLeftWithKeyedStartValues(
        startingValuesDS,
        (q: Queue[Int], v: Int) => q.enqueue(v),
        dataset.col("_2")
      )
      .collect()
      .toMap
    val expected = Map("key1" -> Queue(-1, 1, 2, 3), "key2" -> Queue(-2, 4, 5))
    assert(expected == actual)
  }

  test("sortedFoldLeftByKey with startingValues DS with a number of partitions applies join and fold as expected") {
    val input =
      Seq(("key1", 1), ("key1", 2), ("key1", 3), ("key2", 4), ("key2", 5))
    val startingValues = Seq(("key1", Queue(-1)), ("key2", Queue(-2)))
    val dataset = rand.shuffle(input).toDS()
    val startingValuesDS: Dataset[(String, Queue[Int])] = startingValues.toDS()
    val actualDS = dataset
      .sortedFoldLeftWithKeyedStartValues(
        startingValuesDS,
        (q: Queue[Int], v: Int) => q.enqueue(v),
        numPartitions = 7,
        dataset.col("_2")
      )
      .cache()
    val actual = actualDS.collect().toMap
    val expected = Map("key1" -> Queue(-1, 1, 2, 3), "key2" -> Queue(-2, 4, 5))
    assert(expected == actual)
    assert(actualDS.rdd.getNumPartitions == 7)
    actualDS.unpersist(false)
  }

  test("sortedFoldLeftByKey with startingValues DS fails when key has two start values") {
    val input =
      Seq(("key1", 1), ("key1", 2), ("key1", 3), ("key2", 4), ("key2", 5))
    val startingValues = Seq(("key1", Queue(-1)), ("key1", Queue(-100)), ("key2", Queue(-2)))
    val dataset = rand.shuffle(input).toDS()
    val startingValuesDS: Dataset[(String, Queue[Int])] = startingValues.toDS()
    assertThrows[SparkException] {
      dataset
        .sortedFoldLeftWithKeyedStartValues(
          startingValuesDS,
          (q: Queue[Int], v: Int) => q.enqueue(v),
          dataset.col("_2")
        )
        .collect()
    }
  }

  test("sortedFoldLeftByKey with startingValues DS fails when key has no start values") {
    val input =
      Seq(("key1", 1), ("key1", 2), ("key1", 3), ("key2", 4), ("key2", 5))
    val startingValues = Seq(("key1", Queue(-1)))
    val dataset = rand.shuffle(input).toDS()
    val startingValuesDS: Dataset[(String, Queue[Int])] = startingValues.toDS()
    assertThrows[SparkException] {
      dataset
        .sortedFoldLeftWithKeyedStartValues(
          startingValuesDS,
          (q: Queue[Int], v: Int) => q.enqueue(v),
          dataset.col("_2")
        )
        .collect()
    }
  }

  test("sortedFoldLeftByKey with startingValues DS succeeds when key has no values") {
    val input =
      Seq(("key1", 1), ("key1", 2), ("key1", 3))
    val startingValues = Seq(("key1", Queue(-1)), ("key2", Queue(-2)))
    val dataset = rand.shuffle(input).toDS()
    val startingValuesDS: Dataset[(String, Queue[Int])] = startingValues.toDS()
    val actual = dataset
        .sortedFoldLeftWithKeyedStartValues(
          startingValuesDS,
          (q: Queue[Int], v: Int) => q.enqueue(v),
          dataset.col("_2")
        )
        .collect()
        .toMap
    val expected = Map(
      "key1" -> Queue(-1, 1, 2, 3),
      "key2" -> Queue(-2)
    )
    assert(expected == actual)
  }

  private def foldWithStartValues(
    values: Seq[(String, Int)],
    startValues: Seq[(String, Int)],
    numPartitions: Option[Int]
  ): Map[String, Int] = {
    val dataset = values.toDS()
    val op = (a: Int, v: Int) => a + v
    val result = numPartitions match {
      case Some(num) =>
        dataset.sortedFoldLeftWithKeyedStartValues(startValues.toDS(), op, num, dataset.col("_2"))
      case None =>
        dataset.sortedFoldLeftWithKeyedStartValues(startValues.toDS(), op, dataset.col("_2"))
    }
    result.collect().toMap
  }

  test("operations on an empty dataset return an empty dataset") {
    val dataset = Seq.empty[(String, Int)].toDS()
    val op = (a: Int, v: Int) => a + v
    assert(dataset.sortedGroupByKey(dataset.col("_2")).collect().isEmpty)
    assert(dataset.sortedGroupByKey(7, dataset.col("_2")).collect().isEmpty)
    assert(dataset.sortedFoldLeftByKey(0, op, dataset.col("_2")).collect().isEmpty)
    assert(dataset.sortedFoldLeftByKey(0, op, 7, dataset.col("_2")).collect().isEmpty)
  }

  Seq(None, Some(7)).foreach { numPartitions =>
    test(s"sortedFoldLeftWithKeyedStartValues returns start values when values are empty, numPartitions = $numPartitions") {
      val startValues = Seq("key1" -> 1, "key2" -> 2)
      assert(foldWithStartValues(Seq.empty, startValues, numPartitions) == startValues.toMap)
    }

    test(s"sortedFoldLeftWithKeyedStartValues fails when start values are empty, numPartitions = $numPartitions") {
      val exception = intercept[SparkException] {
        foldWithStartValues(Seq("key1" -> 1), Seq.empty, numPartitions)
      }
      assert(exception.getMessage.contains("Must provide a starting value for every key"))
    }

    test(s"sortedFoldLeftWithKeyedStartValues returns nothing when everything is empty, numPartitions = $numPartitions") {
      assert(foldWithStartValues(Seq.empty, Seq.empty, numPartitions).isEmpty)
    }
  }

  test("sortedFoldLeftWithKeyedStartValues aligns partitions when adaptive execution would coalesce them differently") {
    val confs = Map(
      "spark.sql.adaptive.enabled" -> "true",
      "spark.sql.adaptive.coalescePartitions.enabled" -> "true",
      "spark.sql.adaptive.coalescePartitions.parallelismFirst" -> "false",
      "spark.sql.adaptive.coalescePartitions.minPartitionSize" -> "1",
      "spark.sql.adaptive.advisoryPartitionSizeInBytes" -> "1000"
    )
    val previous = confs.keys.map(k => k -> spark.conf.getOption(k)).toVector
    confs.foreach { case (k, v) => spark.conf.set(k, v) }
    try {
      val keys = 0.until(20).map(i => s"key$i")
      val values = for (key <- keys; value <- 0.until(200)) yield key -> value
      val actual = foldWithStartValues(values, keys.map(_ -> 1), None)
      assert(actual == keys.map(_ -> (1 + 0.until(200).sum)).toMap)
    } finally {
      previous.foreach {
        case (k, Some(v)) => spark.conf.set(k, v)
        case (k, None)    => spark.conf.unset(k)
      }
    }
  }

  test("sortedFoldLeftWithKeyedStartValues works when Spark and Scala order strings differently") {
    // UTF-8 (Spark) puts U+FF5E before U+1F600, and UTF-16 (Scala) puts it after
    val keys = Seq("a", "\uff5e", "\ud83d\ude00")
    val values = keys.flatMap(k => Seq((k, 2), (k, 1))).toDS()
    val startValues = (keys :+ "unused").map(k => (k, k)).toDS()
    val actual = values
      .sortedFoldLeftWithKeyedStartValues[String](startValues, (a: String, v: Int) => a + v, 1, values.col("_2"))
      .collect()
      .toMap
    assert(actual == keys.map(k => k -> s"${k}12").toMap + ("unused" -> "unused"))
  }

  test("sortedFoldLeftWithKeyedStartValues works with an ordering which differs from Spark's") {
    implicit val reversed: Ordering[Int] = Ordering.Int.reverse
    val values = Seq((1, 2), (2, 3), (3, 4)).toDS()
    val startValues = Seq((1, 10), (2, 20), (3, 30)).toDS()
    val actual = values
      .sortedFoldLeftWithKeyedStartValues[Int](startValues, (a: Int, v: Int) => a + v, 1, values.col("_2"))
      .collect()
      .toMap
    assert(actual == Map(1 -> 12, 2 -> 23, 3 -> 34))
  }
}
