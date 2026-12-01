package com.dsp.mr;

import java.io.IOException;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;


public class Job4_SecondarySort {
    public static Job createJob(Configuration conf, Path input, Path output) throws IOException {
        Job job = Job.getInstance(conf, "Job4 Secondary Sort");
        job.setJarByClass(Job4_SecondarySort.class);
        job.setMapperClass(PairsMapper.class);
        job.setPartitionerClass(PrefixPartitioner.class);
        job.setReducerClass(PairsReducer.class);
        job.setMapOutputKeyClass(TrigramProbKey.class);
        job.setMapOutputValueClass(NullWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        return job;
    }

    public static class PairsMapper extends Mapper<LongWritable, Text, TrigramProbKey, NullWritable> {

        @Override 
        protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
                String line = value.toString().trim();
                if (line.isEmpty()) {
                    return;
                }

                String[] parts = line.split("\t");
                if (parts.length < 2) {
                    return;
                }

                String[] words = parts[0].trim().split("\\s+");
                if (words.length < 3) {
                    return;
                }

                double prob = Double.parseDouble(parts[1].trim());
                context.write(
                    new TrigramProbKey(words[0], words[1], words[2], prob), 
                    NullWritable.get()
                );
            }        
    }

    public static class PairsReducer extends Reducer<TrigramProbKey, NullWritable, Text, Text> {
        @Override 
        protected void reduce(TrigramProbKey key, Iterable<NullWritable> values, Context context)
            throws IOException, InterruptedException {
                Text outKey = new Text(key.getW1() + " " + key.getW2() + " " + key.getW3());
                Text outVal = new Text(String.valueOf(key.getProbability()));
                for (NullWritable ignored : values) {
                    context.write(outKey, outVal);
                }
            }
        
    }
}
