package com.dsp;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.ToolRunner;

// Job 1, stripes mode.
// Key:   "w1 w2"                 (the prefix)
// Value: StripeWritable         (w3 -> r0, r1)
//
// The mapper emits one single-entry stripe per retained input line (no per-occurrence expansion).
// Combiner and reducer merge the stripes of a prefix into the H_sum table, the only
// in-memory table the stripes style needs.
// Output line: w1 w2 <TAB> w3:r0:r1,w3:r0:r1,...  (StripeWritable.toString)
public class NgramParserStripes extends NgramParser<StripeWritable> {

  public static class MapperClass extends NgramMapper<StripeWritable> {
    @Override
    protected void emit(Context context, String[] words, int section, long occurrences)
        throws IOException, InterruptedException {
      StripeWritable stripe = new StripeWritable();
      stripe.add(words[2], section == 0 ? occurrences : 0, section == 1 ? occurrences : 0);
      context.write(new Text(words[0] + " " + words[1]), stripe);
    }
  }

  // Local aggregation: merges the stripes of a prefix seen by this mapper.
  public static class CombinerClass extends Reducer<Text, StripeWritable, Text, StripeWritable> {
    @Override
    public void reduce(Text key, Iterable<StripeWritable> values, Context context)
        throws IOException, InterruptedException {
      StripeWritable merged = new StripeWritable();
      for (StripeWritable stripe : values) {
        merged.merge(stripe);
      }
      context.write(key, merged);
    }
  }

  // Final merge: writes the complete stripe for each prefix.
  public static class ReducerClass extends Reducer<Text, StripeWritable, Text, StripeWritable> {
    @Override
    public void reduce(Text key, Iterable<StripeWritable> values, Context context)
        throws IOException, InterruptedException {
      StripeWritable merged = new StripeWritable();
      for (StripeWritable stripe : values) {
        merged.merge(stripe);
      }
      context.write(key, merged);
    }
  }

  @Override
  protected String jobName() {
    return "Ngram Parser (stripes)";
  }

  @Override
  protected Class<? extends Mapper<LongWritable, Text, Text, StripeWritable>> mapperClass() {
    return MapperClass.class;
  }

  @Override
  protected Class<? extends Reducer<Text, StripeWritable, Text, StripeWritable>> combinerClass() {
    return CombinerClass.class;
  }

  @Override
  protected Class<? extends Reducer<Text, StripeWritable, Text, StripeWritable>> reducerClass() {
    return ReducerClass.class;
  }

  @Override
  protected Class<StripeWritable> valueClass() {
    return StripeWritable.class;
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new NgramParserStripes(), args));
  }
}
