package com.dsp;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;

// Job 2, pairs mode scaffold: Text map values. The mapper and reducer hooks are
// empty (see Job2Parser); pairs-specific emit and aggregation go here later.
public class Job2ParserPairs extends Job2Parser<Text> {

  public static class MapperClass extends Job2Mapper<Text> {
  }

  public static class ReducerClass extends Job2Reducer<Text> {
  }

  // Creates the scaffold job for Pipeline: reads trigram counts, writes (no) parameter rows.
  public static Job createJob(Configuration conf, Path trigramCounts, Path output) throws IOException {
    return new Job2ParserPairs().buildJob(conf, trigramCounts, output);
  }

  @Override
  protected Mode mode() {
    return Mode.PAIRS;
  }

  @Override
  protected String jobName() {
    return "Job2 Parameters (pairs)";
  }

  @Override
  protected Class<? extends Mapper<LongWritable, Text, Text, Text>> mapperClass() {
    return MapperClass.class;
  }

  @Override
  protected Class<? extends Reducer<Text, Text, Text, Text>> reducerClass() {
    return ReducerClass.class;
  }

  @Override
  protected Class<Text> valueClass() {
    return Text.class;
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new Job2ParserPairs(), args));
  }
}
