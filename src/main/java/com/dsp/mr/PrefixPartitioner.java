package com.dsp.mr;

import java.util.Objects;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.Partitioner;

public class PrefixPartitioner extends Partitioner<TrigramProbKey, NullWritable> {

    @Override
    public int getPartition(TrigramProbKey key, NullWritable value, int numPartitions) {
        return (Objects.hash(key.getW1(), key.getW2()) & Integer.MAX_VALUE) % numPartitions;
    }
    
}
