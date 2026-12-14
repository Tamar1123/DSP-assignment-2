package com.dsp.mr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Total-order range partitioner on w1 for Job4 pairs (TrigramProbKey).
 * Keys with the same w1 share a partition; partitions ascend with w1, so
 * concatenated part-r-* output is sorted by "w1 w2".
 */
public class PrefixPartitioner extends Partitioner<TrigramProbKey, Text> {

    private int cachedPartitions = -1;
    private String[] cachedBounds;

    @Override
    public int getPartition(TrigramProbKey key, Text value, int numPartitions) {
        if (numPartitions != cachedPartitions) {
            cachedBounds = RangePartitioning.boundaries(numPartitions);
            cachedPartitions = numPartitions;
        }
        return RangePartitioning.partitionOf(key.getW1(), cachedBounds);
    }

}
