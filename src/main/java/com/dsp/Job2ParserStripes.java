package com.dsp;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;

// Job 2, stripes mode: reads Job 1 stripes output ("w1 w2<TAB>w3:r0:r1,..."), one
// prefix per line. Instead of one record per key, the shuffle carries a stripe
// (StatsStripeWritable) keyed by bucket = key mod job2.buckets, where key is r0, r1 or
// r0+r1. The combiner and reducer merge those stripes element-wise; the reducer alone
// flattens the final map into the Job 3 parameter rows "key<TAB>N0,N1,T01,T10", sorted
// by key. Shared logic (contributions, merge-into-table) lives in Job2Parser.
public class Job2ParserStripes extends Job2Parser {

  // Maps one prefix stripe line to at most one stripe per touched bucket. The local
  // stripe map is fresh per line; values are stripe-owned and never reused across
  // lines.
  public static class MapperClass
      extends Mapper<LongWritable, Text, IntWritable, StatsStripeWritable> {
    private final IntWritable outKey = new IntWritable();
    private int buckets;

    @Override
    protected void setup(Context context) {
      buckets = Job2Parser.buckets(context.getConfiguration());
    }

    @Override
    public void map(LongWritable offset, Text line, Context context)
        throws IOException, InterruptedException {
      String lineText = line.toString();
      if (lineText.endsWith("\r")) {
        lineText = lineText.substring(0, lineText.length() - 1);
      }
      String[] parts = lineText.split("\t", -1);
      if (parts.length != 2) {
        context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
        return;
      }
      Map<Integer, StatsStripeWritable> stripes = new TreeMap<Integer, StatsStripeWritable>();
      for (String entry : parts[1].split(",", -1)) {
        String[] fields = entry.split(":", -1);
        long r0;
        long r1;
        try {
          if (fields.length != 3 || fields[0].trim().isEmpty()) {
            throw new NumberFormatException("expected non-empty w3:r0:r1");
          }
          r0 = Long.parseLong(fields[1].trim());
          r1 = Long.parseLong(fields[2].trim());
          if (r0 < 0 || r1 < 0) {
            throw new NumberFormatException("negative count");
          }
        } catch (NumberFormatException e) {
          context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
          continue;
        }
        for (long key : new long[] {r0, r1, r0 + r1}) {
          if (key == 0) {
            continue;
          }
          int bucket = (int) (key % buckets);
          if (!stripes.containsKey(bucket)) {
            stripes.put(bucket, new StatsStripeWritable());
          }
        }
        // Each key's contribution goes to the stripe of its own bucket.
        final Map<Integer, StatsStripeWritable> st = stripes;
        final int nb = buckets;
        contributions(r0, r1, (key, n0, n1, t01, t10) -> {
          StatsStripeWritable one = new StatsStripeWritable();
          one.addRaw(key, n0, n1, t01, t10);
          st.get((int) (key % nb)).merge(one);
        });
      }
      for (Map.Entry<Integer, StatsStripeWritable> e : stripes.entrySet()) {
        outKey.set(e.getKey());
        context.write(outKey, e.getValue());
      }
    }
  }

  // Combines stripes per bucket; input and output types are identical.
  public static class StripeCombiner
      extends Reducer<IntWritable, StatsStripeWritable, IntWritable, StatsStripeWritable> {
    private final StatsStripeWritable sum = new StatsStripeWritable();

    @Override
    public void reduce(IntWritable key, Iterable<StatsStripeWritable> values, Context context)
        throws IOException, InterruptedException {
      sum.clear();
      for (StatsStripeWritable value : values) {
        sum.merge(value);
      }
      context.write(key, sum);
    }
  }

  // Merges all stripes of a bucket into the only in-memory table (one entry per
  // distinct t), then emits the parameter rows sorted by t.
  public static class StripeReducer
      extends Reducer<IntWritable, StatsStripeWritable, LongWritable, FreqStatsWritable> {
    private final Map<Long, FreqStatsWritable> hSum = new TreeMap<Long, FreqStatsWritable>();
    private final LongWritable outKey = new LongWritable();

    @Override
    public void reduce(IntWritable key, Iterable<StatsStripeWritable> values, Context context)
        throws IOException, InterruptedException {
      hSum.clear();
      for (StatsStripeWritable value : values) {
        Job2Parser.mergeIntoStats(hSum, value.getStats());
      }
      for (Map.Entry<Long, FreqStatsWritable> e : hSum.entrySet()) {
        outKey.set(e.getKey());
        context.write(outKey, e.getValue());
      }
    }
  }

  // Creates the Job 2 job for Pipeline: reads stripes trigram counts, writes parameter rows.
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
  protected Class<? extends Mapper> mapperClass() {
    return MapperClass.class;
  }

  @Override
  protected Class<? extends Reducer> reducerClass() {
    return StripeReducer.class;
  }

  @Override
  protected Class<? extends Reducer> combinerClass() {
    return StripeCombiner.class;
  }

  @Override
  protected Class<?> mapOutputKeyClass() {
    return IntWritable.class;
  }

  @Override
  protected Class<?> mapOutputValueClass() {
    return StatsStripeWritable.class;
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new Job2ParserStripes(), args));
  }
}
