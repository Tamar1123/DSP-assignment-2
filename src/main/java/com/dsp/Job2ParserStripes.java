package com.dsp;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.ToolRunner;

// Job 2, stripes mode scaffold: StripeWritable map values. The mapper and reducer
// hooks are empty (see Job2Parser); stripes-specific emit and aggregation go here later.
public class Job2ParserStripes extends Job2Parser<StripeWritable> {

  public static class MapperClass extends Job2Mapper<StripeWritable> {
  }

  public static class ReducerClass extends Job2Reducer<StripeWritable> {
  }

  // Creates the scaffold job for Pipeline: reads trigram counts, writes (no) parameter rows.
  public static Job createJob(Configuration conf, Path trigramCounts, Path output) throws IOException {
    return new Job2ParserStripes().buildJob(conf, trigramCounts, output);
  }

  @Override
  protected Mode mode() {
    return Mode.STRIPES;
  }

  @Override
  protected String jobName() {
    return "Job2 Parameters (stripes)";
  }

  @Override
  protected Class<? extends Mapper<LongWritable, Text, Text, StripeWritable>> mapperClass() {
    return MapperClass.class;
  }

  @Override
  protected Class<? extends Reducer<Text, StripeWritable, Text, Text>> reducerClass() {
    return ReducerClass.class;
  }

  @Override
  protected Class<StripeWritable> valueClass() {
    return StripeWritable.class;
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new Job2ParserStripes(), args));
  }
}
