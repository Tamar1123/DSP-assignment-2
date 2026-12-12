package com.dsp;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;

// Shared scaffold for Job 2 (pairs and stripes), modeled on NgramParser.
//
// SCAFFOLD ONLY: parsing, mapping, combining and reducing are NOT implemented.
// The mapper and reducer hooks below are empty, so a Job 2 run writes no
// parameter rows. Nothing here computes or fabricates N0, N1, T01 or T10.
//
// Input (Job 1 output, text): one line per trigram, JOB3_TRIGRAM_ROW_FORMAT,
//   i.e. "w1 w2 w3 <TAB> r0,r1".
//
// Mapper emit contract (to be implemented): one contribution per Job 1 trigram
// count line. The key is the frequency key (text form of r, see R_INDEX_ASSUMPTION).
// The value carries the trigram's count and section information (its r0 and r1)
// that the reducer needs to aggregate the parameters for that frequency.
//
// Output (Job 3 parameter input, text): one line per frequency,
//   JOB3_PARAM_ROW_FORMAT, i.e. "r <TAB> N0,N1,T01,T10".
//
// V is the map output value type: Text for pairs, StripeWritable for stripes.
public abstract class Job2Parser<V extends Writable> extends Configured implements Tool {

  // Which Job 2 variant a subclass configures.
  public enum Mode { PAIRS, STRIPES }

  // Incremented by the empty mapper hook once per input record it skips.
  public enum Counters { UNIMPLEMENTED_INPUT_RECORDS }

  // Parameter rows that Job 3 (Job3_DeletedEstimation.ParamsMapper) currently reads.
  public static final String JOB3_PARAM_ROW_FORMAT = "r<TAB>N0,N1,T01,T10";

  // Trigram rows that Job 3 (Job3_DeletedEstimation.TrigramMapper) currently reads.
  public static final String JOB3_TRIGRAM_ROW_FORMAT = "w1 w2 w3<TAB>r0,r1";

  // The assumption Job 3 makes when it joins trigrams to parameters.
  public static final String R_INDEX_ASSUMPTION =
      "Job 3 currently indexes each trigram by r = r0 + r1 (total frequency across both halves). "
          + "This only preserves the PR #1 interface; whether the assignment means total frequency "
          + "or per-half frequency is unresolved and is not confirmed here.";

  // Optional hint about Job 3's reducer (documented only; the reducer is not changed).
  public static final String JOB3_REDUCER_FIX_SUGGESTION =
      "Hint: Job3_DeletedEstimation.ProbReducer reads key.getTag() per value, which relies on Hadoop "
          + "updating the reused key while iterating and on params sorting before trigrams. This is "
          + "believed to work; if it ever proves fragile, consider tagging each value (for example "
          + "prefix it with the record tag) or retaining the parameter tuple separately.";

  // Mapper hook for all modes. Empty on purpose: it counts the record and emits nothing.
  // Implementations must follow the emit contract in the class comment.
  public abstract static class Job2Mapper<T extends Writable> extends Mapper<LongWritable, Text, Text, T> {
    @Override
    public void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
      context.getCounter(Counters.UNIMPLEMENTED_INPUT_RECORDS).increment(1);
    }
  }

  // Reducer hook for all modes. Empty on purpose: it emits no parameter rows.
  public abstract static class Job2Reducer<T extends Writable> extends Reducer<Text, T, Text, Text> {
    @Override
    public void reduce(Text key, Iterable<T> values, Context context) throws IOException, InterruptedException {
      // not implemented
    }
  }

  protected abstract Mode mode();

  protected abstract String jobName();

  protected abstract Class<? extends Mapper<LongWritable, Text, Text, V>> mapperClass();

  protected abstract Class<? extends Reducer<Text, V, Text, Text>> reducerClass();

  protected abstract Class<V> valueClass();

  // Builds the scaffold job; the caller's configuration is copied, not modified.
  protected Job buildJob(Configuration conf, Path trigramCounts, Path output) throws IOException {
    Job job = Job.getInstance(new Configuration(conf), jobName());
    job.setJarByClass(getClass());
    job.setMapperClass(mapperClass());
    job.setReducerClass(reducerClass());
    job.setInputFormatClass(TextInputFormat.class);
    job.setOutputFormatClass(TextOutputFormat.class);
    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(valueClass());
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);
    FileInputFormat.addInputPath(job, trigramCounts);
    FileOutputFormat.setOutputPath(job, output);
    return job;
  }

  @Override
  public int run(String[] args) throws Exception {
    if (args.length != 2) {
      System.err.println("usage: " + getClass().getSimpleName() + " <trigram-counts> <output>");
      return 2;
    }
    Job job = buildJob(getConf(), new Path(args[0]), new Path(args[1]));
    return job.waitForCompletion(true) ? 0 : 1;
  }
}
