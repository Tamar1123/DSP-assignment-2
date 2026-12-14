package com.dsp.mr;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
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

    // Compiled once per JVM: split(String) would compile a Pattern per record.
    private static final Pattern WHITESPACE = Pattern.compile("\\s+");

    public static Job createJob(Configuration conf, Path input, Path output) throws IOException {
        Job job = Job.getInstance(conf, "Job4 Secondary Sort");
        job.setJarByClass(Job4_SecondarySort.class);
        String impl = conf.get(IMPL_KEY, IMPL_PAIRS);
        if (IMPL_STRIPES.equals(impl)) {
            job.setMapperClass(StripesMapper.class);
            job.setPartitionerClass(StripesRangePartitioner.class);
            job.setReducerClass(StripesReducer.class);
            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(Text.class);
        } else if (IMPL_PAIRS.equals(impl)) {
            job.setMapperClass(PairsMapper.class);
            job.setPartitionerClass(PrefixPartitioner.class);
            job.setGroupingComparatorClass(PrefixGroupingComparator.class);
            job.setCombinerClass(OrderInversionCombiner.class);
            job.setReducerClass(PairsReducer.class);
            job.setMapOutputKeyClass(TrigramProbKey.class);
            job.setMapOutputValueClass(Text.class);
        } else {
            throw new IllegalArgumentException("Unknown " + IMPL_KEY + ": " + impl);
        }
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        return job;
    }

    // Plain decimal for the final output: Double.toString may emit exponent notation
    // (1.0E-9). Zero, including -0.0, is written as "0".
    private static String plain(double value) {
        if (value == 0.0) {
            return "0";
        }
        if (!Double.isFinite(value)) {
            return String.valueOf(value);
        }
        return BigDecimal.valueOf(value).stripTrailingZeros().toPlainString();
    }

    public enum Counters {
        NON_ONE_TAB,
        NON_THREE_WORDS,
        NON_VALID_PROB,
        ZERO_PREFIX_SUM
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
                String[] words = WHITESPACE.split(parts[0].trim());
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
                // NaN/Infinity parse successfully but cannot be normalized or summed.
                if (!Double.isFinite(prob) || prob < 0) {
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
                // Code-point order, matching the pairs key and the Python analyzer.
                return TrigramProbKey.compareCodepoints(a.w3, b.w3);
            });
            double total = 0;
            for (Candidate c : list) {
                total += c.prob;
            }
            if (total <= 0) {
                context.getCounter(Counters.ZERO_PREFIX_SUM).increment(1);
                return;
            }
            String bigram = key.toString();
            for (Candidate c : list) {
                context.write(new Text(bigram + " " + c.w3), new Text(plain(c.prob / total)));
            }
        }
    }

    public static class PairsMapper extends Mapper<LongWritable, Text, TrigramProbKey, Text> {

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
                String[] words = WHITESPACE.split(parts[0].trim());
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
                // NaN/Infinity parse successfully but cannot be normalized or summed.
                if (!Double.isFinite(prob) || prob < 0) {
                    context.getCounter(Counters.NON_VALID_PROB).increment(1);
                    return;
                }
                // Marker: one per trigram, same key for all trigrams of a prefix, so the
                // combiner collapses them into one record per prefix (order inversion).
                context.write(
                    new TrigramProbKey(words[0], words[1], "", Double.POSITIVE_INFINITY),
                    new Text(String.valueOf(prob))
                );
                // Real record: w3 and prob travel in the key; the value is empty.
                context.write(
                    new TrigramProbKey(words[0], words[1], words[2], prob),
                    new Text("")
                );
            }        
    }

    // Collapses the per-trigram marker records of one prefix into a single marker sum
    // on each map task (all markers of a prefix share one key). Real records (finite
    // probability) are unique per key and pass through unchanged.
    public static class OrderInversionCombiner extends Reducer<TrigramProbKey, Text, TrigramProbKey, Text> {
        @Override
        protected void reduce(TrigramProbKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            if (Double.isInfinite(key.getProbability())) {
                double sum = 0;
                for (Text value : values) {
                    sum += Double.parseDouble(value.toString());
                }
                context.write(key, new Text(String.valueOf(sum)));
                return;
            }
            context.write(key, values.iterator().next());
        }
    }

    public static class PairsReducer extends Reducer<TrigramProbKey, Text, Text, Text> {
        private String lastPrefix;
        private boolean zeroSumCounted;

        @Override
        protected void reduce(TrigramProbKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            String prefix = key.getW1() + " " + key.getW2();
            if (!prefix.equals(lastPrefix)) {
                lastPrefix = prefix;
                zeroSumCounted = false;
            }
            double total = 0;
            for (Text value : values) {
                if (Double.isInfinite(key.getProbability())) {
                    total += Double.parseDouble(value.toString());
                    continue;
                }
                if (total <= 0) {
                    // Count each affected prefix once, not once per trigram.
                    if (!zeroSumCounted) {
                        zeroSumCounted = true;
                        context.getCounter(Counters.ZERO_PREFIX_SUM).increment(1);
                    }
                    return;
                }
                context.write(
                    new Text(prefix + " " + key.getW3()),
                    new Text(plain(key.getProbability() / total))
                );
            }
        }
    }
}
