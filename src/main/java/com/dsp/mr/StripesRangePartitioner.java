package com.dsp.mr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Total-order range partitioner for Job4 stripes: key is "w1 w2"; partitions on w1
 * (see {@link RangePartitioning}) so concatenated output is sorted by "w1 w2".
 */
public class StripesRangePartitioner extends Partitioner<Text, Text> {

    private int cachedPartitions = -1;
    private String[] cachedBounds;

    @Override
    public int getPartition(Text key, Text value, int numPartitions) {
        if (numPartitions != cachedPartitions) {
            cachedBounds = RangePartitioning.boundaries(numPartitions);
            cachedPartitions = numPartitions;
        }
        String s = key.toString();
        int sp = s.indexOf(' ');
        String w1 = sp < 0 ? s : s.substring(0, sp);
        return RangePartitioning.partitionOf(w1, cachedBounds);
    }
}
