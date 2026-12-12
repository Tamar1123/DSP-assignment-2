package com.dsp;

import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import com.dsp.mr.Job3_DeletedEstimation;
import com.dsp.mr.Job4_SecondarySort;

import java.io.IOException;
import java.net.URI;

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

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("[ERROR] program expects 3 arguments");
            return 1;
        }
        String impl = getConf().get(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_PAIRS);
        System.out.println("impl = " + impl);
        Path counts = new Path(args[1], "job1_counts"); 
        String ready = getConf().get("params.path");
        Path params = (ready != null) ? new Path(ready) : new Path(args[1], "job2_params");
        Path probs = new Path(args[1], "job3_probs");
        Path result = new Path(args[1], "final");
        Job job1 = createJob1(getConf(), new Path(args[0]), counts, args[2]);
        Job job2 = (ready != null) ? null : createJob2(getConf(), counts, params);
        if (!job1.waitForCompletion(true)) {             
            return 1;
        }
        long n0 = job1.getCounters().findCounter(NgramParserPairs.Counters.TOTAL_N0).getValue();
        long n1 = job1.getCounters().findCounter(NgramParserPairs.Counters.TOTAL_N1).getValue();
        long n = n0 + n1;
        System.out.println("N0 = " + n0 + ", N1 = " + n1 + ", N = " + n);
        if (job2 != null && !job2.waitForCompletion(true)) {
            return 1;
        }
        Job job3 = Job3_DeletedEstimation.createJob(new Configuration(getConf()), counts, params, probs, n);
        if (!job3.waitForCompletion(true)) {
            return 1;
        }
        Job job4 = Job4_SecondarySort.createJob(new Configuration(getConf()), probs, result);
        if (!job4.waitForCompletion(true)) {
            return 1;
        }
        return 0;
    }

    public static class SamplingMapper extends NgramParserPairs.MapperClass {
        @Override
        public void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            int percent = context.getConfiguration().getInt("sample.percent", 100);
            String ngram = line.toString().split("\t")[0];
            if ((ngram.hashCode() & Integer.MAX_VALUE) % 100 < percent) {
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
        Job job = Job.getInstance(conf, "Job1 Trigram Count");
        job.setJarByClass(Pipeline.class);      
        job.setMapperClass(SamplingMapper.class);
        job.setPartitionerClass(NgramParserPairs.PartitionerClass.class);
        if (conf.getBoolean("use.combiner", true)) { 
            job.setCombinerClass(NgramParserPairs.CombinerClass.class);
        }
        job.setReducerClass(NgramParserPairs.ReducerClass.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        if (conf.get("input.format", "sequence").equals("text")) {
            job.setInputFormatClass(TextInputFormat.class);
        } else {
            job.setInputFormatClass(SequenceFileInputFormat.class);
        }
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        job.addCacheFile(new URI(stopWords + "#eng-stopwords.txt"));
        return job;
    }

    // Job 2 is scaffold-only: the mapper and reducer hooks are empty and aggregation is not
    // implemented, so Job 3 will see no valid parameter rows until it is. Pipeline Job 1 is
    // pairs-only, so the stripes Job 2 here is scaffold wiring only.
    static Job createJob2(Configuration conf, Path trigramCounts, Path output) throws Exception {
        String impl = conf.get(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_PAIRS);
        if (Job4_SecondarySort.IMPL_PAIRS.equals(impl)) {
            return Job2ParserPairs.createJob(conf, trigramCounts, output);
        } else if (Job4_SecondarySort.IMPL_STRIPES.equals(impl)) {
            return Job2ParserStripes.createJob(conf, trigramCounts, output);
        }
        throw new IllegalArgumentException("Unknown " + Job4_SecondarySort.IMPL_KEY + ": " + impl);
    }
    
}
