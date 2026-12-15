package net.gonzberg.spark.sorting.util

import BufferedIteratorHelper.iterHeadOption
import org.apache.spark.Partitioner
import org.apache.spark.rdd.RDD

import scala.reflect.ClassTag

private[sorting] object SortHelpers {

  /** Sorts by the whole SecondarySortKey while partitioning by its key alone.
    * @param partitioned whether rdd is already partitioned by partitioner, in
    *                    which case Spark can sort it without another shuffle
    */
  private def sortWithinKeyPartitions[K: Ordering, S: Ordering, V: ClassTag](
    rdd: RDD[(SecondarySortKey[K, S], V)],
    partitioner: Partitioner,
    partitioned: Boolean
  ): RDD[(SecondarySortKey[K, S], V)] = {
    val sortPartitioner = new SecondarySortPartitioner(partitioner)
    // Spark skips the shuffle only when the RDD's own partitioner equals the
    // requested one, and a HashPartitioner never equals our wrapper
    val input =
      if (partitioned) new KnownPartitionerRDD(rdd, sortPartitioner) else rdd
    input.repartitionAndSortWithinPartitions(sortPartitioner)
  }

  def repartitionAndSort[K: Ordering, V: Ordering](
    rdd: RDD[(K, V)],
    partitioner: Partitioner
  ): RDD[(K, V)] = {
    val keyed = rdd.mapPartitions(_.map { case (key, value) =>
      (SecondarySortKey(key, value), ())
    })
    val sorted = sortWithinKeyPartitions(
      keyed,
      partitioner,
      partitioned = rdd.partitioner == Some(partitioner)
    )
    new KnownPartitionerRDD(
      sorted.mapPartitions(_.map(_._1.toTuple)),
      partitioner
    )
  }

  def repartitionAndSort[K: Ordering, V: ClassTag, A: Ordering](
    rdd: RDD[(K, V)],
    by: V => A,
    partitioner: Partitioner
  ): RDD[(K, V)] = {
    val keyed = rdd.mapPartitions(_.map { case (key, value) =>
      (SecondarySortKey(key, by(value)), value)
    })
    val sorted = sortWithinKeyPartitions(
      keyed,
      partitioner,
      partitioned = rdd.partitioner == Some(partitioner)
    )
    new KnownPartitionerRDD(
      sorted.mapPartitions(_.map { case (SecondarySortKey(k, _), v) =>
        (k, v)
      }),
      partitioner
    )
  }

  def modifyResourcePreparationAndOp[R, R1, V, A](
    prepareResource: R => R1,
    op: (R1, V) => A
  ): R => V => A = {
    def newOp(resource: R): V => A = {
      val preparedResource = prepareResource(resource)
      op(preparedResource, _)
    }

    newOp
  }

  def joinAndApply[K, R, V, A](
    op: R => V => A
  )(resourcesIter: Iterator[(K, R)], valuesIter: Iterator[(K, Iterator[V])])(
    implicit keyOrdering: Ordering[K]
  ): Iterator[(K, A)] = {
    import keyOrdering.mkOrderingOps

    val resourceOptionIter = resourcesIter.map(Some(_))
    val valueOptionIter = valuesIter.map(Some(_))
    val zippedValuesAndResources =
      resourceOptionIter.zipAll(valueOptionIter, None, None)
    for {
      (maybeResource, maybeValue) <- zippedValuesAndResources
      (resourceKey, resource) = maybeResource.getOrElse(
        throw new IllegalArgumentException(
          "Must provide a resource for every key"
        )
      )
      (valueKey, values) = maybeValue.getOrElse(
        throw new IllegalArgumentException("Must provide a value for every key")
      )
      _ = require(resourceKey >= valueKey, "Must provide a value for every key")
      _ = require(
        resourceKey <= valueKey,
        "Must provide a resource for every key"
      )
      valueFunction = op(resource)
      value <- values
    } yield {
      valueKey -> valueFunction(value)
    }
  }

  private[util] def zipByKeyForFold[K, V, A](
    startValuesIter: Iterator[(K, A)],
    valuesIter: Iterator[(K, Iterator[V])]
  )(implicit
    keyOrdering: Ordering[K]
  ): Iterator[(K, (Option[A], Option[Iterator[V]]))] = {
    import keyOrdering.mkOrderingOps
    var prevKey: Option[K] = None
    val bufferedStartValues = startValuesIter.buffered
    val bufferedValues = valuesIter.buffered

    def advanceStart(
      k: K,
      a: A
    ): Option[(K, (Option[A], Option[Iterator[V]]))] = {
      bufferedStartValues.next()
      prevKey = Some(k)
      Some((k, (Some(a), None)))
    }

    def advanceValues(
      k: K,
      vs: Iterator[V]
    ): Option[(K, (Option[A], Option[Iterator[V]]))] = {
      bufferedValues.next()
      prevKey = Some(k)
      Some((k, (None, Some(vs))))
    }

    Iterator
      .continually {
        (
          iterHeadOption(bufferedStartValues),
          iterHeadOption(bufferedValues)
        ) match {
          // Nothing left
          case (None, None) => None

          // An iterator had a repeat or went backwards
          case (Some((k, _)), _) if prevKey.isDefined && k <= prevKey.get =>
            throw new IllegalArgumentException(
              "Start values cannot have duplicated or out-of-order keys"
            )
          case (_, Some((k, _))) if prevKey.isDefined && k <= prevKey.get =>
            throw new IllegalArgumentException(
              "Values cannot have duplicated or out-of-order groupings"
            )

          // Only starting values left
          case (Some((k, a)), None) => advanceStart(k, a)

          // Only values left
          case (None, Some((k, vs))) => advanceValues(k, vs)

          // Start value key comes first
          case (Some((ka, a)), Some((kv, _))) if ka < kv => advanceStart(ka, a)

          // Value key comes first
          case (Some((ka, _)), Some((kv, vs))) if ka > kv =>
            advanceValues(kv, vs)

          // Start and value match on key
          case (Some((ka, a)), Some((kv, vs))) =>
            bufferedStartValues.next()
            bufferedValues.next()
            prevKey = Some(ka)
            Some((ka, (Some(a), Some(vs))))
        }
      }
      .takeWhile(_.isDefined)
      .map(_.get)
  }

  def joinAndFold[K, V, A](
    op: (A, V) => A
  )(startValuesIter: Iterator[(K, A)], valuesIter: Iterator[(K, Iterator[V])])(
    implicit keyOrdering: Ordering[K]
  ): Iterator[(K, A)] = {
    for {
      (key, (maybeStartValue, maybeValues)) <- zipByKeyForFold(
        startValuesIter,
        valuesIter
      )
      startValue = maybeStartValue.getOrElse(
        throw new IllegalArgumentException(
          "Must provide a starting value for every key"
        )
      )
    } yield {
      key -> maybeValues.iterator.flatten.foldLeft(startValue)(op)
    }
  }

  /** Like joinAndFold, but for iterators whose keys were sorted by something
    * other than an Ordering[K], such as Spark SQL. Both must be sorted the same
    * way, with equal keys adjacent.
    *
    * Every group of values needs a start value, so a start key which does not
    * match the next group can only be a key without values. This means keys need
    * only be compared for equality.
    */
  def joinAndFoldByKeyEquality[K, V, A](op: (A, V) => A)(
    startValuesIter: Iterator[(K, A)],
    valuesIter: Iterator[(K, Iterator[V])]
  ): Iterator[(K, A)] = {
    val bufferedValues = valuesIter.buffered

    new Iterator[(K, A)] {
      private var prevKey: Option[K] = None

      override def hasNext: Boolean = {
        if (!startValuesIter.hasNext && bufferedValues.hasNext)
          throw new IllegalArgumentException(
            "Must provide a starting value for every key"
          )
        startValuesIter.hasNext
      }

      override def next(): (K, A) = {
        if (!hasNext) throw new NoSuchElementException("next on empty iterator")
        val (key, startValue) = startValuesIter.next()
        if (prevKey.exists(_ == key))
          throw new IllegalArgumentException(
            "Start values cannot have duplicated keys"
          )
        prevKey = Some(key)
        if (bufferedValues.hasNext && bufferedValues.head._1 == key)
          key -> bufferedValues.next()._2.foldLeft(startValue)(op)
        else
          key -> startValue
      }
    }
  }
}
