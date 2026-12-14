package com.dsp;

import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import com.dsp.mr.Job3_DeletedEstimation;
import com.dsp.mr.Job4_SecondarySort;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Pipeline extends Configured implements Tool {

    static final String REDUCERS_KEY = "reducers";
    static final String BUCKETS_KEY = "job2.buckets";
    static final String SAMPLE_PERCENT_KEY = "sample.percent";

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("[ERROR] program expects 3 arguments");
            return 1;
        }
        int percent = getConf().getInt(SAMPLE_PERCENT_KEY, 100);
        if (percent < 1 || percent > 100) {
            System.err.println("[ERROR] " + SAMPLE_PERCENT_KEY + " must be 1..100, got " + percent);
            return 2;
        }
        String impl = getConf().get(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_PAIRS);
        String ready = getConf().get("params.path");
        System.out.println("impl = " + impl);
        Path counts = new Path(args[1], "job1_counts"); 
        Path params = (ready != null) ? new Path(ready) : new Path(args[1], "job2_params");
        Path probs = new Path(args[1], "job3_probs");
        Path result = new Path(args[1], "final");
        int reducers = reducers(getConf());
        Job job1 = createJob1(getConf(), new Path(args[0]), counts, args[2]);
        Job job2 = (ready != null) ? null : createJob2(getConf(), counts, params);
        if (!job1.waitForCompletion(true)) {             
            return 1;
        }
        long n0 = job1.getCounters().findCounter(NgramParser.Counters.TOTAL_N0).getValue();
        long n1 = job1.getCounters().findCounter(NgramParser.Counters.TOTAL_N1).getValue();
        long n = n0 + n1;
        System.out.println("N0 = " + n0 + ", N1 = " + n1 + ", N = " + n);
        if (n == 0) {
            System.err.println("N = 0: Job 1 retained no trigrams (empty input or all records filtered)");
            return 1;
        }
        if (job2 != null && !job2.waitForCompletion(true)) {
            return 1;
        }
        if (job2 != null && failed(job2, Job2Parser.Counters.BAD_TRIGRAM_LINE, "BAD_TRIGRAM_LINE",
                "malformed Job 2 input lines")) {
            return 1;
        }
        Job job3 = Job3_DeletedEstimation.createJob(new Configuration(getConf()), counts, params, probs, n,
                Job4_SecondarySort.IMPL_STRIPES.equals(impl));
        if (!job3.waitForCompletion(true)) {
            return 1;
        }
        long missing = job3.getCounters().findCounter(Job3_DeletedEstimation.Counters.MISSING_PARAMS).getValue();
        long skipped = job3.getCounters().findCounter(Job3_DeletedEstimation.Counters.ZERO_DENOMINATOR_TRIGRAMS).getValue();
        System.out.println("Skipped 0/0 trigrams = " + skipped);
        if (missing > 0) {
            System.err.println("MISSING_PARAMS = " + missing + ": trigrams without a parameter row");
            return 1;
        }
        long duplicates = job3.getCounters().findCounter(Job3_DeletedEstimation.Counters.DUPLICATE_PARAMS).getValue();
        if (duplicates > 0) {
            System.err.println("DUPLICATE_PARAMS = " + duplicates + ": duplicate parameter rows for the same r (first value kept)");
            return 1;
        }
        if (failed(job3, Job3_DeletedEstimation.Counters.BAD_PARAMS_LINE, "BAD_PARAMS_LINE",
                "malformed parameter rows")
                || failed(job3, Job3_DeletedEstimation.Counters.BAD_TRIGRAM_LINE, "BAD_TRIGRAM_LINE",
                "malformed Job 3 trigram lines")) {
            return 1;
        }
        Job job4 = Job4_SecondarySort.createJob(new Configuration(getConf()), probs, result);
        applyReducers(job4, reducers);
        if (!job4.waitForCompletion(true)) {
            return 1;
        }
        if (failed(job4, Job4_SecondarySort.Counters.NON_ONE_TAB, "NON_ONE_TAB", "lines without one TAB")
                || failed(job4, Job4_SecondarySort.Counters.NON_THREE_WORDS, "NON_THREE_WORDS",
                "lines whose key is not three words")
                || failed(job4, Job4_SecondarySort.Counters.NON_VALID_PROB, "NON_VALID_PROB",
                "lines with a non-numeric probability")) {
            return 1;
        }
        return 0;
    }

    // Prints an error and returns true when a job dropped records under the given counter.
    private static boolean failed(Job job, Enum<?> counter, String name, String meaning) throws IOException {
        long count = job.getCounters().findCounter(counter).getValue();
        if (count > 0) {
            System.err.println(name + " = " + count + ": " + meaning);
            return true;
        }
        return false;
    }

    // sample.percent: keeps a fixed share of trigrams (by hash of the trigram text).
    // Called only when percent < 100; the percentage is read once per task in setup().
    private static boolean sampled(int percent, Text line) {
        // indexOf instead of split("\t"): no Pattern is compiled per record.
        String text = line.toString();
        int tab = text.indexOf('\t');
        String ngram = tab >= 0 ? text.substring(0, tab) : text;
        return (ngram.hashCode() & Integer.MAX_VALUE) % 100 < percent;
    }

    public static class SamplingMapper extends NgramParserPairs.MapperClass {
        private int percent;

        @Override
        protected void setup(Context context) throws IOException {
            super.setup(context);
            percent = context.getConfiguration().getInt(SAMPLE_PERCENT_KEY, 100);
        }

        @Override
        public void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            if (percent >= 100 || sampled(percent, line)) {
                super.map(offset, line, context);
            }
        }
    }

    public static class SamplingStripesMapper extends NgramParserStripes.MapperClass {
        private int percent;

        @Override
        protected void setup(Context context) throws IOException {
            super.setup(context);
            percent = context.getConfiguration().getInt(SAMPLE_PERCENT_KEY, 100);
        }

        @Override
        public void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            if (percent >= 100 || sampled(percent, line)) {
                super.map(offset, line, context);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new Pipeline(), args);
        System.exit(exitCode);
    }

    private static Job createJob1(Configuration conf, Path input, Path output, String stopWords)
        throws Exception {
        boolean stripes = Job4_SecondarySort.IMPL_STRIPES.equals(
                conf.get(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_PAIRS));
        conf.set(NgramParser.STOPWORDS_PATH, stopWords);
        Job job = Job.getInstance(conf, stripes ? "Job1 Trigram Count (stripes)" : "Job1 Trigram Count");
        job.setJarByClass(Pipeline.class);
        job.setOutputKeyClass(Text.class);
        if (stripes) {
            job.setMapperClass(SamplingStripesMapper.class);
            job.setPartitionerClass(NgramParser.PartitionerClass.class);
            if (conf.getBoolean("use.combiner", true)) {
                job.setCombinerClass(NgramParserStripes.CombinerClass.class);
            }
            job.setReducerClass(NgramParserStripes.ReducerClass.class);
            job.setOutputValueClass(StripeWritable.class);
        } else {
            job.setMapperClass(SamplingMapper.class);
            job.setPartitionerClass(NgramParserPairs.PartitionerClass.class);
            if (conf.getBoolean("use.combiner", true)) {
                job.setCombinerClass(NgramParserPairs.CombinerClass.class);
            }
            job.setReducerClass(NgramParserPairs.ReducerClass.class);
            job.setOutputValueClass(Text.class);
        }
        if (conf.get("input.format", "sequence").equals("text")) {
            job.setInputFormatClass(TextInputFormat.class);
        } else {
            job.setInputFormatClass(SequenceFileInputFormat.class);
        }
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        applyReducers(job, reducers(conf));
        return job;
    }

    // reducers: optional -Dreducers=N. 0 (default) keeps the Hadoop default; negative is rejected.
    static int reducers(Configuration conf) {
        int reducers = conf.getInt(REDUCERS_KEY, 0);
        if (reducers < 0) {
            throw new IllegalArgumentException(REDUCERS_KEY + " must be >= 0, got " + reducers);
        }
        return reducers;
    }

    static void applyReducers(Job job, int reducers) {
        if (reducers > 0) {
            job.setNumReduceTasks(reducers);
        }
    }

    // impl.style selects the variant for Job 1 (NgramParserPairs or NgramParserStripes output),
    // Job 2 (Job2ParserPairs or Job2ParserStripes) and Job 4. Default is pairs. Job 3 reads
    // Job 1 counts directly: pairs as "w1 w2 w3<TAB>r0,r1", stripes via StripeTrigramMapper
    // from "w1 w2<TAB>w3:r0:r1,...". Job 2 keys statistics by total r = r0 + r1 (see
    // Job2Parser.R_INDEX_ASSUMPTION). A supplied params.path bypasses Job 2.
    static Job createJob2(Configuration conf, Path trigramCounts, Path output) throws Exception {
        String impl = conf.get(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_PAIRS);
        int reducers = reducers(conf);
        Job job;
        if (Job4_SecondarySort.IMPL_PAIRS.equals(impl)) {
            job = Job2ParserPairs.createJob(conf, trigramCounts, output);
        } else if (Job4_SecondarySort.IMPL_STRIPES.equals(impl)) {
            // Stripes shuffle by bucket = key % job2.buckets; one bucket per reducer.
            Configuration stripeConf = new Configuration(conf);
            if (reducers > 0 && conf.get(BUCKETS_KEY) == null) {
                stripeConf.setInt(BUCKETS_KEY, reducers);
            }
            job = Job2ParserStripes.createJob(stripeConf, trigramCounts, output);
        } else {
            throw new IllegalArgumentException("Unknown " + Job4_SecondarySort.IMPL_KEY + ": " + impl);
        }
        applyReducers(job, reducers);
        return job;
    }
    
}
