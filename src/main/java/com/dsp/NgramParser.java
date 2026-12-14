package com.dsp;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;

// Shared base for Job 1 parsers (pairs and stripes).
// Input line:  w1 w2 w3 <TAB> year <TAB> occurrences <TAB> pages <TAB> books
// Subclasses set the output key and value in emit() and supply the reducers.
// V is the map output and reduce value type: Text for pairs, StripeWritable for stripes.
public abstract class NgramParser<V extends Writable> extends Configured implements Tool {

  public enum Counters { TOTAL_N0, TOTAL_N1 }

  public static final String STOPWORDS_PATH = "stopwords.path";

  // Compile-time zone: these patterns are compiled once per JVM/task, never per record.
  // Job 1 sees ~10^9 input lines, so String.matches()/String.split() (which compile a
  // Pattern on every call) would recompile them line by line.
  private static final Pattern TRIGRAM_PATTERN = Pattern.compile("\\p{L}+ \\p{L}+ \\p{L}+");
  private static final Pattern TAB = Pattern.compile("\t");
  private static final Pattern SPACE = Pattern.compile(" ");

  private Job job; // last submitted job, kept so callers can read its counters

  // Mapper shared by all modes: validates lines, drops stop-word trigrams,
  // and assigns each (ngram, year) line to Part 0 or Part 1 by hash.
  public abstract static class NgramMapper<T extends Writable> extends Mapper<LongWritable, Text, Text, T> {

    private Set<String> stopWords = new HashSet<>();

    // Loads the stop-word file named by the "stopwords.path" job property (local or s3://).
    @Override
    protected void setup(Context context) throws IOException {
      Configuration conf = context.getConfiguration();
      Path path = new Path(conf.get(STOPWORDS_PATH));
      FileSystem fs = path.getFileSystem(conf);
      try (BufferedReader reader = new BufferedReader(
          new InputStreamReader(fs.open(path), StandardCharsets.UTF_8))) {
        String line;
        while ((line = reader.readLine()) != null) {
          String word = line.trim().toLowerCase(Locale.ROOT);
          if (!word.isEmpty()) {
            stopWords.add(word);
          }
        }
      }
    }

    @Override
    public void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
      String[] fields = TAB.split(line.toString());
      if (fields.length < 3) {
        return; // malformed line
      }
      String ngram = fields[0];
      if (!TRIGRAM_PATTERN.matcher(ngram).matches()) {
        return; // must be exactly 3 alphabetic words
      }
      String[] words = SPACE.split(ngram);
      for (String word : words) {
        if (stopWords.contains(word.toLowerCase(Locale.ROOT))) {
          return; // drop trigrams that contain a stop word
        }
      }

      long occurrences;
      try {
        occurrences = Long.parseLong(fields[2]);
      } catch (NumberFormatException e) {
        return; // occurrences is not an integer
      }
      if (occurrences <= 0) {
        return;
      }
      // Part by hash of (ngram, year): deterministic per line, so the same trigram's
      // different years can fall in different parts.
      int section = (fields[0] + "\t" + fields[1]).hashCode() & 1;
      context.getCounter(section == 1 ? Counters.TOTAL_N1 : Counters.TOTAL_N0).increment(occurrences);
      emit(context, words, section, occurrences);
    }

    // Subclasses write the key and value for one trigram occurrence.
    protected abstract void emit(Context context, String[] words, int section, long occurrences)
        throws IOException, InterruptedException;
  }

  // Hadoop's hashCode can be negative, so mask the sign bit before the modulo.
  public static class PartitionerClass<T extends Writable> extends Partitioner<Text, T> {
    @Override
    public int getPartition(Text key, T value, int numPartitions) {
      return (key.hashCode() & Integer.MAX_VALUE) % numPartitions;
    }
  }

  protected abstract String jobName();

  protected abstract Class<? extends Mapper<LongWritable, Text, Text, V>> mapperClass();

  protected abstract Class<? extends Reducer<Text, V, Text, V>> combinerClass();

  protected abstract Class<? extends Reducer<Text, V, Text, V>> reducerClass();

  protected abstract Class<V> valueClass();

  @Override
  public int run(String[] args) throws Exception {
    if (args.length != 3) {
      System.err.println("usage: " + getClass().getSimpleName() + " <input> <output> <stopwords>");
      return 2;
    }
    Configuration conf = getConf();
    conf.set(STOPWORDS_PATH, args[2]);

    job = Job.getInstance(conf, jobName());
    job.setJarByClass(getClass());
    job.setMapperClass(mapperClass());
    job.setPartitionerClass(PartitionerClass.class);
    if (conf.getBoolean("use.combiner", true)) {
      job.setCombinerClass(combinerClass());
    }
    job.setReducerClass(reducerClass());

    // -Dinput.format=text for local samples, sequence for the S3 dataset
    if (conf.get("input.format", "sequence").equals("text")) {
      job.setInputFormatClass(TextInputFormat.class);
    } else {
      job.setInputFormatClass(SequenceFileInputFormat.class);
    }
    job.setOutputFormatClass(TextOutputFormat.class);

    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(valueClass());
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(valueClass());

    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    return job.waitForCompletion(true) ? 0 : 1;
  }

  // Value of a counter from the last run(); throws if run() has not completed.
  public long counter(Counters counter) throws IOException {
    if (job == null) {
      throw new IllegalStateException("run() has not been called");
    }
    return job.getCounters().findCounter(counter).getValue();
  }

  // Hadoop task counters (MAP_OUTPUT_RECORDS, REDUCE_INPUT_RECORDS, ...) from the last run().
  public long taskCounter(TaskCounter counter) throws IOException {
    if (job == null) {
      throw new IllegalStateException("run() has not been called");
    }
    return job.getCounters().findCounter(counter).getValue();
  }
}
