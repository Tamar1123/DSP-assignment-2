package com.dsp.mr;

import java.util.Objects;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

public class PrefixPartitioner extends Partitioner<TrigramProbKey, Text> {

    @Override
    public int getPartition(TrigramProbKey key, Text value, int numPartitions) {
        return (Objects.hash(key.getW1(), key.getW2()) & Integer.MAX_VALUE) % numPartitions;
    }
    
}
