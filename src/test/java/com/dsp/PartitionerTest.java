package com.dsp;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;

class PartitionerTest {

    // Keys must spread over every reducer, not just stay in range.
    @Test
    void keysSpreadAcrossAllPartitions() {
        int partitions = 4;
        int keys = 1000;
        NgramParser.PartitionerClass<Text> partitioner = new NgramParser.PartitionerClass<>();
        int[] hits = new int[partitions];
        for (int i = 0; i < keys; i++) {
            hits[partitioner.getPartition(new Text("w" + i + " a b"), new Text("1,0"), partitions)]++;
        }
        for (int p = 0; p < partitions; p++) {
            assertTrue(hits[p] > keys / partitions / 2, "partition " + p + " got " + hits[p] + " keys");
        }
    }
}
