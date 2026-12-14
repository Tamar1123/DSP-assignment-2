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
        MISSING_PARAMS,
        DUPLICATE_PARAMS,
        ZERO_DENOMINATOR_PARAMS,
        ZERO_DENOMINATOR_TRIGRAMS
    }

    public static Job createJob(Configuration conf, Path trigramCounts, Path params, Path output, long n) 
        throws IOException {
            return createJob(conf, trigramCounts, params, output, n, false);
    }

    // stripesCounts: trigramCounts is Job 1 stripes output ("w1 w2<TAB>w3:r0:r1,...").
    public static Job createJob(Configuration conf, Path trigramCounts, Path params, Path output, long n,
            boolean stripesCounts) throws IOException {
            conf.setLong(N_KEY, n);
            Job job = Job.getInstance(conf, "Job3 Deleted Estimation");
            MultipleInputs.addInputPath(job, params, TextInputFormat.class, ParamsMapper.class);
            MultipleInputs.addInputPath(job, trigramCounts, TextInputFormat.class,
                    stripesCounts ? StripeTrigramMapper.class : TrigramMapper.class);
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

    // Validates the configured N, distinguishing unset (-1) from invalid (<= 0).
    // Package-private static so the message logic is unit-testable.
    static long validateN(long n) {
        if (n == -1) {
            throw new IllegalStateException(N_KEY + " is not set");
        }
        if (n <= 0) {
            throw new IllegalStateException(N_KEY + " must be > 0, got " + n);
        }
        return n;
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

    // Reads Job 1 stripes output and emits one trigram per entry, keyed by r0 + r1, with
    // the same value shape as TrigramMapper ("w1 w2 w3").
    public static class StripeTrigramMapper extends Mapper<LongWritable, Text, FreqTagKey, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }
            String[] parts = line.split("\t");
            if (parts.length != 2 || parts[0].trim().split(" ").length != 2) {
                context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
                return;
            }
            String prefix = parts[0].trim();
            for (String entry : parts[1].trim().split(",")) {
                String[] fields = entry.split(":");
                if (fields.length != 3 || fields[0].trim().isEmpty()) {
                    context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
                    continue;
                }
                long r;
                try {
                    r = Long.parseLong(fields[1].trim()) + Long.parseLong(fields[2].trim());
                } catch (NumberFormatException e) {
                    context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
                    continue;
                }
                context.write(
                        new FreqTagKey(r, FreqTagKey.TAG_TRIGRAM),
                        new Text(prefix + " " + fields[0].trim()));
            }
        }
    }

    public static class ProbReducer extends Reducer<FreqTagKey, Text, Text, DoubleWritable> {

        private long n;

        @Override
        protected void setup(Context context) {
            n = validateN(context.getConfiguration().getLong(N_KEY, -1));
        }

        @Override
        protected void reduce(FreqTagKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            boolean haveParams = false;
            boolean zeroDenom = false;
            double prob = 0;

            for (Text value : values) {
                if (key.getTag() == FreqTagKey.TAG_PARAMS) {
                    if (haveParams) {
                        // A second parameter row for the same r is corrupt input: keep the
                        // first value (deterministic output) and report the duplicate.
                        context.getCounter(Counters.DUPLICATE_PARAMS).increment(1);
                        continue;
                    }
                    String[] p = value.toString().split(",");

                    long n0  = Long.parseLong(p[0].trim());
                    long n1  = Long.parseLong(p[1].trim());
                    long t01 = Long.parseLong(p[2].trim());
                    long t10 = Long.parseLong(p[3].trim());
                    if (n0 + n1 == 0) {
                        // 0/0: probability undefined; this row's trigrams are skipped.
                        context.getCounter(Counters.ZERO_DENOMINATOR_PARAMS).increment(1);
                        zeroDenom = true;
                        haveParams = true;
                        continue;
                    }
                    prob = (double) (t01 + t10) / ((double) n * (n0 + n1));
                    haveParams = true;
                } else if (!haveParams) {
                   context.getCounter(Counters.MISSING_PARAMS).increment(1);
                } else if (zeroDenom) {
                    context.getCounter(Counters.ZERO_DENOMINATOR_TRIGRAMS).increment(1);
                } else {
                    context.write(new Text(value.toString()), new DoubleWritable(prob));
                }
            }
        }
    }
}
