package com.dsp;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.ToolRunner;

// Job 1, pairs mode: one record per trigram with value "section:occurrences".
// Output line: w1 w2 w3 <TAB> r0,r1
public class NgramParserPairs extends NgramParser<Text> {

  public static class MapperClass extends NgramMapper<Text> {
    @Override
    protected void emit(Context context, String[] words, int section, long occurrences)
        throws IOException, InterruptedException {
      context.write(new Text(String.join(" ", words)), new Text(section + ":" + occurrences));
    }
  }

  // Sums "section:count" values into {sum of section 0, sum of section 1}.
  static long[] sumSections(Iterable<Text> values) {
    long[] sums = new long[2];
    for (Text value : values) {
      String[] parts = value.toString().split(":");
      sums[Integer.parseInt(parts[0])] += Long.parseLong(parts[1]);
    }
    return sums;
  }

  // Local aggregation: same "section:sum" format as the mapper output.
  public static class CombinerClass extends Reducer<Text, Text, Text, Text> {
    @Override
    public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
      long[] sums = sumSections(values);
      for (int section = 0; section < 2; section++) {
        if (sums[section] > 0) {
          context.write(key, new Text(section + ":" + sums[section]));
        }
      }
    }
  }

  // Final sum: writes "r0,r1" for each trigram.
  public static class ReducerClass extends Reducer<Text, Text, Text, Text> {
    @Override
    public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
      long[] sums = sumSections(values);
      context.write(key, new Text(sums[0] + "," + sums[1]));
    }
  }

  @Override
  protected String jobName() {
    return "Ngram Parser (pairs)";
  }

  @Override
  protected Class<? extends Mapper<LongWritable, Text, Text, Text>> mapperClass() {
    return MapperClass.class;
  }

  @Override
  protected Class<? extends Reducer<Text, Text, Text, Text>> combinerClass() {
    return CombinerClass.class;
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
    System.exit(ToolRunner.run(new Configuration(), new NgramParserPairs(), args));
  }
}
