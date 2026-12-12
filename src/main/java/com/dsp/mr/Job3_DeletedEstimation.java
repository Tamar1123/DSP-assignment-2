package com.dsp.mr;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.mapreduce.Reducer;

public class Job3_DeletedEstimation {
    public static final String N_KEY = "deleted.estimation.N";

    public enum Counters {
        BAD_PARAMS_LINE,
        BAD_TRIGRAM_LINE,
        MISSING_PARAMS
    }

    public static Job createJob(Configuration conf, Path trigramCounts, Path params, Path output, long n) 
        throws IOException {
            conf.setLong(N_KEY, n);
            Job job = Job.getInstance(conf, "Job3 Deleted Estimation");
            MultipleInputs.addInputPath(job, params, TextInputFormat.class, ParamsMapper.class);
            MultipleInputs.addInputPath(job, trigramCounts, TextInputFormat.class, TrigramMapper.class);
            job.setPartitionerClass(FreqPartitioner.class);
            job.setGroupingComparatorClass(FreqGroupingComparator.class);
            job.setReducerClass(ProbReducer.class);
            job.setMapOutputKeyClass(FreqTagKey.class);
            job.setMapOutputValueClass(Text.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(DoubleWritable.class);
            FileOutputFormat.setOutputPath(job, output);
            job.setJarByClass(Job3_DeletedEstimation.class);
            return job;
    }

    public static class ParamsMapper extends Mapper<LongWritable, Text, FreqTagKey, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }
            String[] parts = line.split("\t");
            if (parts.length != 2) {
                context.getCounter(Counters.BAD_PARAMS_LINE).increment(1);
                return;
            }
            String[] fields = parts[1].trim().split(",");
            if (fields.length != 4) {
                context.getCounter(Counters.BAD_PARAMS_LINE).increment(1);
                return;
            }
            long r;
            try {
                r = Long.parseLong(parts[0].trim());
                for (String f : fields) {
                    Long.parseLong(f.trim());
                }
            } catch (NumberFormatException e) {
                context.getCounter(Counters.BAD_PARAMS_LINE).increment(1);
                return;
            }

            context.write(
                    new FreqTagKey(r, FreqTagKey.TAG_PARAMS),
                    new Text(parts[1].trim()));

        }

    }

    public static class TrigramMapper extends Mapper<LongWritable, Text, FreqTagKey, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }
            String[] parts = line.split("\t");
            if (parts.length != 2) {
                context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
                return;
            }
            String[] counts = parts[1].trim().split(",");
            if (counts.length != 2) {
                context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
                return;
            }

            long r;
            try {
                r = Long.parseLong(counts[0].trim()) + Long.parseLong(counts[1].trim());
            } catch (NumberFormatException e) {
                context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
                return;
            }

            context.write(
                    new FreqTagKey(r, FreqTagKey.TAG_TRIGRAM),
                    new Text(parts[0].trim()));
        }
    }

    public static class ProbReducer extends Reducer<FreqTagKey, Text, Text, DoubleWritable> {

        private long n;

        @Override
        protected void setup(Context context) {
            n = context.getConfiguration().getLong(N_KEY, -1);
            if (n <= 0) {
                throw new IllegalStateException(N_KEY + " is not set");
            }
        }

        @Override
        protected void reduce(FreqTagKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            boolean haveParams = false;
            double prob = 0;

            for (Text value : values) {
                if (key.getTag() == FreqTagKey.TAG_PARAMS) {
                    String[] p = value.toString().split(",");

                    long n0  = Long.parseLong(p[0].trim());
                    long n1  = Long.parseLong(p[1].trim());
                    long t01 = Long.parseLong(p[2].trim());
                    long t10 = Long.parseLong(p[3].trim());
                    prob = (double) (t01 + t10) / ((double) n * (n0 + n1));
                    haveParams = true;
                } else if (!haveParams) {
                   context.getCounter(Counters.MISSING_PARAMS).increment(1);
                } else {
                    context.write(new Text(value.toString()), new DoubleWritable(prob));
                }
            }
        }
    }
}
