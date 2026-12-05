package com.dsp.mr;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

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

    public static final String IMPL_KEY = "impl.style";
    public static final String IMPL_PAIRS = "pairs";
    public static final String IMPL_STRIPES = "stripes";

    public static Job createJob(Configuration conf, Path input, Path output) throws IOException {
        Job job = Job.getInstance(conf, "Job4 Secondary Sort");
        job.setJarByClass(Job4_SecondarySort.class);
        String impl = conf.get(IMPL_KEY, IMPL_PAIRS);
        if (IMPL_STRIPES.equals(impl)) {
            job.setMapperClass(StripesMapper.class);
            job.setReducerClass(StripesReducer.class);
            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(Text.class);
        } else if (IMPL_PAIRS.equals(impl)) {
            job.setMapperClass(PairsMapper.class);
            job.setPartitionerClass(PrefixPartitioner.class);
            job.setReducerClass(PairsReducer.class);
            job.setMapOutputKeyClass(TrigramProbKey.class);
            job.setMapOutputValueClass(NullWritable.class);
        } else {
            throw new IllegalArgumentException("Unknown " + IMPL_KEY + ": " + impl);
        }
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        return job;
    }

    public enum Counters {
        NON_ONE_TAB,
        NON_THREE_WORDS,
        NON_VALID_PROB
    }

    public static class StripesMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override 
        protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
                String line = value.toString().trim();
                if (line.isEmpty()) {
                    return;
                }

                String[] parts = line.split("\t");
                if (parts.length != 2) {
                    context.getCounter(Counters.NON_ONE_TAB).increment(1);
                    return;
                }
                String[] words = parts[0].trim().split("\\s+");
                if (words.length != 3) {
                    context.getCounter(Counters.NON_THREE_WORDS).increment(1);
                    return;
                }
                double prob;
                try {
                    prob = Double.parseDouble(parts[1].trim());
                }  
                catch (NumberFormatException e){
                    context.getCounter(Counters.NON_VALID_PROB).increment(1);
                    return;
                }
                context.write(
                    new Text(words[0] + " " + words[1]),
                    new Text(words[2] + "\t" + prob)
                );
        }      
    }

    public static class StripesReducer extends Reducer<Text, Text, Text, Text> {
        private static class Candidate {
            final String w3;
            final double prob;

            Candidate(String w3, double prob) {
                this.w3 = w3;
                this.prob = prob;
            }
        }

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            List<Candidate> list = new ArrayList<>();
            for (Text value : values) {
                String[] parts = value.toString().split("\t");
                list.add(new Candidate(parts[0], Double.parseDouble(parts[1])));
            }
            Collections.sort(list, (a, b) -> {
                int cmp = Double.compare(b.prob, a.prob);
                if (cmp != 0) return cmp;
                return a.w3.compareTo(b.w3);
            });
            String bigram = key.toString();
            for (Candidate c : list) {
                context.write(new Text(bigram + " " + c.w3), new Text(String.valueOf(c.prob)));
            }
        }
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
                if (parts.length != 2) {
                    context.getCounter(Counters.NON_ONE_TAB).increment(1);
                    return;
                }
                String[] words = parts[0].trim().split("\\s+");
                if (words.length != 3) {
                    context.getCounter(Counters.NON_THREE_WORDS).increment(1);
                    return;
                }
                double prob;
                try {
                    prob = Double.parseDouble(parts[1].trim());
                }  
                catch (NumberFormatException e){
                    context.getCounter(Counters.NON_VALID_PROB).increment(1);
                    return;
                }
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
