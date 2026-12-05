package com.dsp.mr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

public class FreqPartitioner extends Partitioner <FreqTagKey, Text>  {

    @Override
    public int getPartition(FreqTagKey key, Text value, int numPartitions) {
        return (Long.hashCode(key.getR()) & Integer.MAX_VALUE) % numPartitions;
    }
}
