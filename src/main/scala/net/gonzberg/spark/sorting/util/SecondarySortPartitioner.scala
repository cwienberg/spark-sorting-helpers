package net.gonzberg.spark.sorting.util

import org.apache.spark.Partitioner

private[sorting] class SecondarySortPartitioner(
  private val partitioner: Partitioner
) extends Partitioner
    with Serializable {

  override def numPartitions: Int = partitioner.numPartitions

  override def getPartition(key: Any): Int = {
    key match {
      case value: SecondarySortKey[_, _] =>
        partitioner.getPartition(value.key)
      case _ =>
        partitioner.getPartition(key)
    }
  }

  override def equals(obj: Any): Boolean = obj match {
    case other: SecondarySortPartitioner => partitioner == other.partitioner
    case _                               => partitioner == obj
  }

  override def hashCode(): Int = partitioner.hashCode()
}
