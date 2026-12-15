package net.gonzberg.spark.sorting.util

import org.apache.spark.HashPartitioner
import org.scalatest.funsuite.AnyFunSuite

class SecondarySortPartitionerTest extends AnyFunSuite {

  test("SecondarySortPartitioner works as expected") {
    val innerPartitioner = new HashPartitioner(3)
    val outerPartitioner =
      new SecondarySortPartitioner(innerPartitioner)
    assert(outerPartitioner.numPartitions == 3)
    assert(outerPartitioner == innerPartitioner)
    assert(outerPartitioner.hashCode == innerPartitioner.hashCode)
    assert(
      outerPartitioner.getPartition("abc") == innerPartitioner
        .getPartition("abc")
    )
    assert(
      outerPartitioner.getPartition(("key", 0)) == innerPartitioner
        .getPartition(("key", 0))
    )
    assert(
      outerPartitioner.getPartition(SecondarySortKey("key", 0)) == innerPartitioner.getPartition("key")
    )
    assert(
      outerPartitioner.getPartition((4, 0)) == innerPartitioner
        .getPartition((4, 0))
    )
    assert(
      outerPartitioner.getPartition(SecondarySortKey(4, 0)) == innerPartitioner
        .getPartition(4)
    )
  }

  test("SecondarySortPartitioners are equal when their inner partitioners are") {
    val partitioner = new SecondarySortPartitioner(new HashPartitioner(3))
    assert(partitioner == new SecondarySortPartitioner(new HashPartitioner(3)))
    assert(partitioner != new SecondarySortPartitioner(new HashPartitioner(4)))
  }
}
