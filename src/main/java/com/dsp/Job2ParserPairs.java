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

// Job 2, pairs mode: emits each trigram's contributions (keys r0, r1, and the r0+r1
// marker for two-sided trigrams) directly, one record per contribution. See
// Job2Parser.contributions for the single definition of that contract.
public class Job2ParserPairs extends Job2Parser {

  // Maps one Job 1 trigram line to its contributions (keys r0, r1, and r0+r1 when both
  // halves are positive).
  public static class MapperClass
      extends Mapper<LongWritable, Text, LongWritable, FreqStatsWritable> {
    private final LongWritable outKey = new LongWritable();
    private final FreqStatsWritable outValue = new FreqStatsWritable();

    @Override
    public void map(LongWritable offset, Text line, Context context)
        throws IOException, InterruptedException {
      long r0;
      long r1;
      try {
        String[] parts = line.toString().trim().split("\t");
        if (parts.length != 2) {
          throw new NumberFormatException("expected 2 tab-separated fields");
        }
        String[] counts = parts[1].split(",");
        if (counts.length != 2) {
          throw new NumberFormatException("expected r0,r1");
        }
        r0 = Long.parseLong(counts[0].trim());
        r1 = Long.parseLong(counts[1].trim());
        if (r0 < 0 || r1 < 0) {
          throw new NumberFormatException("negative count");
        }
      } catch (NumberFormatException e) {
        context.getCounter(Counters.BAD_TRIGRAM_LINE).increment(1);
        return;
      }
      contributions(r0, r1, (key, n0, n1, t01, t10) -> {
        try {
          outKey.set(key);
          outValue.set(n0, n1, t01, t10);
          context.write(outKey, outValue);
        } catch (IOException | InterruptedException e) {
          throw new RuntimeException(e);
        }
      });
    }
  }

  // Creates the Job 2 job for Pipeline: reads trigram counts, writes parameter rows.
  public static Job createJob(Configuration conf, Path trigramCounts, Path output)
      throws IOException {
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
  protected Class<? extends Mapper<LongWritable, Text, LongWritable, FreqStatsWritable>>
      mapperClass() {
    return MapperClass.class;
  }

  @Override
  protected Class<? extends Reducer<LongWritable, FreqStatsWritable,
      LongWritable, FreqStatsWritable>> reducerClass() {
    return SumReducer.class;
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new Job2ParserPairs(), args));
  }
}
