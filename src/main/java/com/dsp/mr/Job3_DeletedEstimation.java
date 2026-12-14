package com.dsp.mr;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Job3_DeletedEstimation {
    public static final String N_KEY = "deleted.estimation.N";
    public static final String PARAMS_PATH_KEY = "params.path";

    // Counters that flag a broken run (BAD_PARAMS_LINE, BAD_TRIGRAM_LINE, MISSING_PARAMS,
    // DUPLICATE_PARAMS, ZERO_DENOMINATOR_PARAMS) increment at most once per task: Pipeline
    // only checks > 0, so a broken full run must not pay 10^9 counter updates.
    // ZERO_DENOMINATOR_TRIGRAMS stays per trigram: it is an expected per-record count.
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
        conf.set(PARAMS_PATH_KEY, params.toString());
        Job job = Job.getInstance(conf, "Job3 Deleted Estimation");
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(job, trigramCounts);
        job.setMapperClass(stripesCounts ? StripeTrigramMapper.class : TrigramMapper.class);
        // Map-only: no join shuffle remains, so map output is written directly (part-m-*).
        // Job 4 reads job3_probs as a directory and does not depend on part-r-* names.
        job.setNumReduceTasks(0);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);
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

    private static final class Params {
        private final double probability;
        private final boolean zeroDenominator;

        private Params(double probability, boolean zeroDenominator) {
            this.probability = probability;
            this.zeroDenominator = zeroDenominator;
        }
    }

    private abstract static class TrigramMapperBase
            extends Mapper<LongWritable, Text, Text, DoubleWritable> {
        private long n;
        private Map<Long, Params> paramsByR;
        private final Text outputKey = new Text();
        private final DoubleWritable outputValue = new DoubleWritable();
        private boolean badParamsLineCounted;
        private boolean badTrigramLineCounted;
        private boolean missingParamsCounted;
        private boolean duplicateParamsCounted;
        private boolean zeroDenominatorParamsCounted;

        @Override
        protected void setup(Context context) throws IOException {
            n = validateN(context.getConfiguration().getLong(N_KEY, -1));
            paramsByR = loadParams(context);
        }

        private Map<Long, Params> loadParams(Context context) throws IOException {
            Configuration conf = context.getConfiguration();
            String configuredPath = conf.get(PARAMS_PATH_KEY);
            if (configuredPath == null || configuredPath.trim().isEmpty()) {
                throw new IllegalStateException(PARAMS_PATH_KEY + " is not set");
            }
            Path paramsPath = new Path(configuredPath);
            FileSystem fs = paramsPath.getFileSystem(conf);
            FileStatus[] files = fs.isDirectory(paramsPath) ? fs.listStatus(paramsPath) : new FileStatus[] {
                fs.getFileStatus(paramsPath)
            };
            Arrays.sort(files, (left, right) -> left.getPath().toString().compareTo(right.getPath().toString()));

            Map<Long, Params> loaded = new HashMap<>();
            for (FileStatus status : files) {
                String name = status.getPath().getName();
                if (!status.isFile() || name.startsWith("_") || name.startsWith(".")) {
                    continue;
                }
                try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                        fs.open(status.getPath()), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        loadParamsLine(line, loaded, context);
                    }
                }
            }
            return loaded;
        }

        private void loadParamsLine(String value, Map<Long, Params> loaded, Context context) {
            String line = value.trim();
            if (line.isEmpty()) {
                return;
            }
            String[] parts = line.split("\\t");
            if (parts.length != 2) {
                countBadParamsLine(context);
                return;
            }
            String[] fields = parts[1].trim().split(",");
            if (fields.length != 4) {
                countBadParamsLine(context);
                return;
            }
            long r;
            long n0;
            long n1;
            long t01;
            long t10;
            try {
                r = Long.parseLong(parts[0].trim());
                n0 = Long.parseLong(fields[0].trim());
                n1 = Long.parseLong(fields[1].trim());
                t01 = Long.parseLong(fields[2].trim());
                t10 = Long.parseLong(fields[3].trim());
            } catch (NumberFormatException e) {
                countBadParamsLine(context);
                return;
            }
            if (loaded.containsKey(r)) {
                if (!duplicateParamsCounted) {
                    duplicateParamsCounted = true;
                    context.getCounter(Counters.DUPLICATE_PARAMS).increment(1);
                }
                return;
            }

            double denominatorCounts = (double) n0 + (double) n1;
            if (denominatorCounts == 0.0) {
                if (!zeroDenominatorParamsCounted) {
                    zeroDenominatorParamsCounted = true;
                    context.getCounter(Counters.ZERO_DENOMINATOR_PARAMS).increment(1);
                }
                loaded.put(r, new Params(0.0, true));
                return;
            }
            double probability = ((double) t01 + (double) t10) / ((double) n * denominatorCounts);
            loaded.put(r, new Params(probability, false));
        }

        protected final void emitTrigram(long r, String trigram, Context context)
                throws IOException, InterruptedException {
            Params params = paramsByR.get(r);
            if (params == null) {
                if (!missingParamsCounted) {
                    missingParamsCounted = true;
                    context.getCounter(Counters.MISSING_PARAMS).increment(1);
                }
                return;
            }
            if (params.zeroDenominator) {
                // Expected per-record count, not a failure: stays per trigram.
                context.getCounter(Counters.ZERO_DENOMINATOR_TRIGRAMS).increment(1);
                return;
            }
            outputKey.set(trigram);
            outputValue.set(params.probability);
            context.write(outputKey, outputValue);
        }

        private void countBadParamsLine(Context context) {
            if (!badParamsLineCounted) {
                badParamsLineCounted = true;
                context.getCounter(Counters.BAD_PARAMS_LINE).increment(1);
            }
        }

        // Subclasses count malformed trigram lines through this guard.
        protected final void countBadTrigram(Context context) {
            if (!badTrigramLineCounted) {
                badTrigramLineCounted = true;
                context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
            }
        }
    }

    public static class TrigramMapper extends TrigramMapperBase {
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }
            String[] parts = line.split("\\t");
            if (parts.length != 2) {
                countBadTrigram(context);
                return;
            }
            String[] counts = parts[1].trim().split(",");
            if (counts.length != 2) {
                countBadTrigram(context);
                return;
            }
            long r;
            try {
                r = Long.parseLong(counts[0].trim()) + Long.parseLong(counts[1].trim());
            } catch (NumberFormatException e) {
                countBadTrigram(context);
                return;
            }
            emitTrigram(r, parts[0].trim(), context);
        }
    }

    // Reads Job 1 stripes output and emits one trigram per entry.
    public static class StripeTrigramMapper extends TrigramMapperBase {
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }
            String[] parts = line.split("\\t");
            if (parts.length != 2 || parts[0].trim().split(" ").length != 2) {
                countBadTrigram(context);
                return;
            }
            String prefix = parts[0].trim();
            for (String entry : parts[1].trim().split(",")) {
                String[] fields = entry.split(":");
                if (fields.length != 3 || fields[0].trim().isEmpty()) {
                    countBadTrigram(context);
                    continue;
                }
                long r;
                try {
                    r = Long.parseLong(fields[1].trim()) + Long.parseLong(fields[2].trim());
                } catch (NumberFormatException e) {
                    countBadTrigram(context);
                    continue;
                }
                emitTrigram(r, prefix + " " + fields[0].trim(), context);
            }
        }
    }
}
