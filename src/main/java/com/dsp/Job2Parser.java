package com.dsp;

import java.io.IOException;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;

// Job 2: frequency statistics (N_r^0, N_r^1, T_r^01, T_r^10) for deleted estimation.
//
// Input (Job 1 output, text):
//   Pairs: one trigram per line, "w1 w2 w3<TAB>r0,r1".
//   Stripes: one prefix per line, "w1 w2<TAB>w3:r0:r1,w3:r0:r1,...".
//
// Mapper contract (both modes): each trigram emits its contributions (see contributions()):
// key r0 -> (1,0,r1,0), key r1 -> (0,1,0,r0), and, only when r0 > 0 and r1 > 0,
// key r0+r1 -> zero marker.
//   Pairs: the contributions of each trigram line, emitted directly.
//   Stripes: one prefix line per stripe; contributions are summed per key in a local
//   StatsStripeWritable per bucket and emitted once per touched bucket.
// The contributions() emitter and the element-wise merge helper (mergeIntoStats)
// are defined only here. Pairs uses SumReducer as combiner and
// reducer; stripes uses its own stripe combiner/reducer, which delegate the merge
// to mergeIntoStats. Toggle the combiner with use.combiner (default true); both
// combiners are element-wise, so they are safe.
//
// Output (Job 3 parameter input, text): one line per frequency,
//   JOB3_PARAM_ROW_FORMAT, i.e. "r <TAB> N0,N1,T01,T10".
//
// The subclasses provide the mode, job name, mapper and reducer; job wiring,
// types, combiner toggle and the contract constants live here.
public abstract class Job2Parser extends Configured implements Tool {

  // Which Job 2 variant a subclass configures.
  public enum Mode { PAIRS, STRIPES }

  // BAD_TRIGRAM_LINE counts malformed input: pairs increments once per malformed line;
  // stripes increments once per malformed prefix line and once per invalid entry in a valid line.
  public enum Counters { BAD_TRIGRAM_LINE }

  // Parameter rows that Job 3 loads in its trigram mapper setup.
  public static final String JOB3_PARAM_ROW_FORMAT = "r<TAB>N0,N1,T01,T10";

  // Pairs-format trigram rows that Job 3's TrigramMapper reads.
  public static final String JOB3_TRIGRAM_ROW_FORMAT = "w1 w2 w3<TAB>r0,r1";

  // The assumption Job 3 makes when it looks up trigram parameters.
  public static final String R_INDEX_ASSUMPTION =
      "r is the total trigram frequency r = r0 + r1 (lecturer's answer). Job 2 accumulates "
          + "exact per-half statistics at keys r0 and r1, plus a zero marker at r0 + r1 when "
          + "both halves are positive (a one-sided trigram already has row r0 + r1 as key r0 "
          + "or r1); Job 3 looks each trigram up on r = r0 + r1.";

  // Total frequency r = r0 + r1: the key Job 3 looks up. Job 2's contributions are
  // keyed by r0, r1 and (when both are positive) r0 + r1 (see contributions), not by totalR.
  public static long totalR(long r0, long r1) {
    return r0 + r1;
  }

  // Callback receiving one (key, n0, n1, t01, t10) contribution.
  public interface Sink {
    void emit(long key, long n0, long n1, long t01, long t10);
  }

  // The contributions of one trigram (r0, r1); key 0 is never looked up and is skipped:
  //   key r0 -> (1,0,r1,0); key r1 -> (0,1,0,r0);
  //   key r0+r1 -> (0,0,0,0) zero marker, only when r0 > 0 && r1 > 0. For a one-sided
  //   trigram r0+r1 equals r0 or r1, which already has a row from the emitted key.
  // The single definition shared by both modes.
  public static void contributions(long r0, long r1, Sink sink) {
    if (r0 > 0) {
      sink.emit(r0, 1, 0, r1, 0);
    }
    if (r1 > 0) {
      sink.emit(r1, 0, 1, 0, r0);
    }
    if (r0 > 0 && r1 > 0) {
      sink.emit(r0 + r1, 0, 0, 0, 0);
    }
  }

  // Element-wise sum of source statistics into table, sharing structure but never
  // retaining the source value objects. Used by the stripe combiner/reducer path.
  public static void mergeIntoStats(Map<Long, FreqStatsWritable> table,
      Map<Long, FreqStatsWritable> source) {
    for (Map.Entry<Long, FreqStatsWritable> e : source.entrySet()) {
      FreqStatsWritable acc = table.get(e.getKey());
      if (acc == null) {
        acc = new FreqStatsWritable();
        table.put(e.getKey(), acc);
      }
      acc.add(e.getValue());
    }
  }

  // Sums the four statistics per key. Input and output types are identical,
  // so it is used both as the combiner and as the reducer in both modes.
  public static class SumReducer
      extends Reducer<LongWritable, FreqStatsWritable, LongWritable, FreqStatsWritable> {
    private final FreqStatsWritable sum = new FreqStatsWritable();

    @Override
    public void reduce(LongWritable key, Iterable<FreqStatsWritable> values, Context context)
        throws IOException, InterruptedException {
      sum.set(0, 0, 0, 0);
      for (FreqStatsWritable v : values) {
        sum.add(v);
      }
      context.write(key, sum);
    }
  }

  protected abstract Mode mode();

  protected abstract String jobName();

  // Extension points: each mode supplies its mapper and reducer. The reducer type is
  // also used as the default combiner; modes whose shuffle types differ from the
  // reducer's input/output types override combinerClass() instead.
  protected abstract Class<? extends Mapper> mapperClass();

  protected abstract Class<? extends Reducer> reducerClass();

  protected Class<? extends Reducer> combinerClass() {
    return reducerClass();
  }

  // Shuffle types. Pairs uses the default LongWritable/FreqStatsWritable; stripes
  // overrides them with IntWritable bucket / StatsStripeWritable.
  protected Class<?> mapOutputKeyClass() {
    return LongWritable.class;
  }

  protected Class<?> mapOutputValueClass() {
    return FreqStatsWritable.class;
  }

  // Number of shuffle buckets for the stripes mode. Always validated, even for
  // pairs, so a bad configuration fails fast rather than in a task.
  protected static int buckets(Configuration conf) {
    int buckets = conf.getInt("job2.buckets", 1);
    if (buckets < 1) {
      throw new IllegalArgumentException("job2.buckets must be >= 1, got " + buckets);
    }
    return buckets;
  }

  // Builds the job; the caller's configuration is copied, not modified.
  protected Job buildJob(Configuration conf, Path trigramCounts, Path output) throws IOException {
    Job job = Job.getInstance(new Configuration(conf), jobName());
    job.setJarByClass(getClass());
    job.setMapperClass(mapperClass());
    job.setReducerClass(reducerClass());
    if (job.getConfiguration().getBoolean("use.combiner", true)) {
      job.setCombinerClass(combinerClass());
    }
    buckets(job.getConfiguration());
    job.setInputFormatClass(TextInputFormat.class);
    job.setOutputFormatClass(TextOutputFormat.class);
    job.setMapOutputKeyClass(mapOutputKeyClass());
    job.setMapOutputValueClass(mapOutputValueClass());
    job.setOutputKeyClass(LongWritable.class);
    job.setOutputValueClass(FreqStatsWritable.class);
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
