package com.dsp;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

// Job 1, pairs mode: counts each trigram in Part 0 and Part 1.
// Input line:  w1 w2 w3 <TAB> year <TAB> occurrences <TAB> pages <TAB> books
// Output line: w1 w2 w3 <TAB> r0,r1
public class NgramParserPairs extends Configured implements Tool {

  public enum Counters { TOTAL_N0, TOTAL_N1 }

  public static class MapperClass extends Mapper<LongWritable, Text, Text, Text> {

    private Set<String> stopWords = new HashSet<>();
    private boolean isSection1 = false; // alternating flag gives a 50/50 split

    @Override
    protected void setup(Context context) throws java.io.IOException {
      // stop word file is localized by the distributed cache under this name
      for (String line : Files.readAllLines(Paths.get("eng-stopwords.txt"), StandardCharsets.UTF_8)) {
        stopWords.add(line.trim().toLowerCase());
      }
    }

    @Override
    public void map(LongWritable offset, Text line, Context context) throws java.io.IOException, InterruptedException {
      String[] fields = line.toString().split("\t");
      if (fields.length < 3) {
        return; // malformed line
      }
      String ngram = fields[0];
      if (!ngram.matches("\\p{L}+ \\p{L}+ \\p{L}+")) {
        return; // must be exactly 3 alphabetic words
      }
      for (String word : ngram.split(" ")) {
        if (stopWords.contains(word.toLowerCase())) {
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

      String section = isSection1 ? "1" : "0";
      context.getCounter(isSection1 ? Counters.TOTAL_N1 : Counters.TOTAL_N0).increment(occurrences);
      context.write(new Text(ngram), new Text(section + ":" + occurrences));
      isSection1 = !isSection1; //flip the section for the next line
    }
  }

  // Local aggregation: same "s:sum" format as the mapper output.
  public static class CombinerClass extends Reducer<Text, Text, Text, Text> {
    @Override
    public void reduce(Text key, Iterable<Text> values, Context context) throws java.io.IOException, InterruptedException {
      long[] sums = new long[2];
      for (Text value : values) {
        String[] parts = value.toString().split(":");
        sums[Integer.parseInt(parts[0])] += Long.parseLong(parts[1]);
      }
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
    public void reduce(Text key, Iterable<Text> values, Context context) throws java.io.IOException, InterruptedException {
      long[] sums = new long[2];
      for (Text value : values) {
        String[] parts = value.toString().split(":");
        sums[Integer.parseInt(parts[0])] += Long.parseLong(parts[1]);
      }
      context.write(key, new Text(sums[0] + "," + sums[1]));
    }
  }

  // Hadoop's hashCode can be negative, so mask the sign bit before the modulo.
  public static class PartitionerClass extends Partitioner<Text, Text> {
    @Override
    public int getPartition(Text key, Text value, int numPartitions) {
      return (key.hashCode() & Integer.MAX_VALUE) % numPartitions;
    }
  }

  @Override
  public int run(String[] args) throws Exception {
    if (args.length != 3) {
      System.err.println("usage: NgramParserPairs <input> <output> <stopwords>");
      return 2;
    }
    Configuration conf = getConf();

    Job job = Job.getInstance(conf, "Ngram Parser (pairs)");
    job.setJarByClass(NgramParserPairs.class);
    job.setMapperClass(MapperClass.class);
    job.setPartitionerClass(PartitionerClass.class);
    if (conf.getBoolean("use.combiner", true)) {
      job.setCombinerClass(CombinerClass.class);
    }
    job.setReducerClass(ReducerClass.class);

    // -Dinput.format=text for local samples, sequence for the S3 dataset
    if (conf.get("input.format", "sequence").equals("text")) {
      job.setInputFormatClass(TextInputFormat.class);
    } else {
      job.setInputFormatClass(SequenceFileInputFormat.class);
    }
    job.setOutputFormatClass(TextOutputFormat.class);

    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(Text.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);

    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    job.addCacheFile(new java.net.URI(args[2] + "#eng-stopwords.txt"));

    return job.waitForCompletion(true) ? 0 : 1;
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new NgramParserPairs(), args));
  }
}
