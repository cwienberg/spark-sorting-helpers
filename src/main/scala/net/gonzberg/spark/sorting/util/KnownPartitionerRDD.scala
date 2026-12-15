package net.gonzberg.spark.sorting.util

import org.apache.spark.{Partition, Partitioner, TaskContext}
import org.apache.spark.rdd.RDD

import scala.reflect.ClassTag

/** Declares the partitioner of an RDD without moving any data. The caller must
  * guarantee that the RDD really is partitioned by knownPartitioner.
  */
private[util] class KnownPartitionerRDD[T: ClassTag](
  prev: RDD[T],
  knownPartitioner: Partitioner
) extends RDD[T](prev) {

  @transient override val partitioner: Option[Partitioner] =
    Some(knownPartitioner)

  override protected def getPartitions: Array[Partition] =
    firstParent[T].partitions

  override def compute(split: Partition, context: TaskContext): Iterator[T] =
    firstParent[T].iterator(split, context)
}
