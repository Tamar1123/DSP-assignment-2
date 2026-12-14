package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Job2ParserTest {

    @TempDir
    java.nio.file.Path tmp;

    private static Configuration localConf() {
        Configuration conf = new Configuration(false);
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    void contractConstantsDocumentJob3Assumptions() {
        assertEquals("r<TAB>N0,N1,T01,T10", Job2Parser.JOB3_PARAM_ROW_FORMAT);
        assertEquals("w1 w2 w3<TAB>r0,r1", Job2Parser.JOB3_TRIGRAM_ROW_FORMAT);
        assertTrue(Job2Parser.R_INDEX_ASSUMPTION.contains("r0 + r1"));
        assertTrue(Job2Parser.R_INDEX_ASSUMPTION.toLowerCase().contains("total"));
    }

    @Test
    void modesAreDistinct() {
        Job2ParserPairs pairs = new Job2ParserPairs();
        Job2ParserStripes stripes = new Job2ParserStripes();
        assertEquals(Job2Parser.Mode.PAIRS, pairs.mode());
        assertEquals(Job2Parser.Mode.STRIPES, stripes.mode());
        assertNotEquals(pairs.jobName(), stripes.jobName());
    }

    @Test
    void pairsCreateJobConfiguresJob() throws Exception {
        Job job = Job2ParserPairs.createJob(localConf(), new Path("in"), new Path("out"));
        assertEquals("Job2 Parameters (pairs)", job.getJobName());
        assertEquals(Job2ParserPairs.MapperClass.class, job.getMapperClass());
        assertEquals(Job2Parser.SumReducer.class, job.getReducerClass());
        assertEquals(Job2Parser.SumReducer.class, job.getCombinerClass());
        assertEquals(TextInputFormat.class, job.getInputFormatClass());
        assertEquals(TextOutputFormat.class, job.getOutputFormatClass());
        assertEquals(LongWritable.class, job.getMapOutputKeyClass());
        assertEquals(FreqStatsWritable.class, job.getMapOutputValueClass());
        assertEquals(LongWritable.class, job.getOutputKeyClass());
        assertEquals(FreqStatsWritable.class, job.getOutputValueClass());
        assertEquals("out", TextOutputFormat.getOutputPath(job).getName());
    }

    @Test
    void stripesCreateJobConfiguresJob() throws Exception {
        Job job = Job2ParserStripes.createJob(localConf(), new Path("in"), new Path("out"));
        assertEquals("Job2 Parameters (stripes)", job.getJobName());
        assertEquals(Job2ParserStripes.MapperClass.class, job.getMapperClass());
        assertEquals(Job2ParserStripes.StripeReducer.class, job.getReducerClass());
        assertEquals(Job2ParserStripes.StripeCombiner.class, job.getCombinerClass());
        assertEquals(IntWritable.class, job.getMapOutputKeyClass());
        assertEquals(StatsStripeWritable.class, job.getMapOutputValueClass());
        assertEquals(LongWritable.class, job.getOutputKeyClass());
        assertEquals(FreqStatsWritable.class, job.getOutputValueClass());
    }

    @Test
    void stripesCreateJobDefaultsToOneBucket() throws Exception {
        Job job = Job2ParserStripes.createJob(localConf(), new Path("in"), new Path("out"));
        assertEquals(1, job.getConfiguration().getInt("job2.buckets", 1));
    }

    @Test
    void stripesCreateJobRejectsInvalidBucketCounts() throws Exception {
        for (int buckets : new int[] {0, -1}) {
            Configuration conf = localConf();
            conf.setInt("job2.buckets", buckets);
            assertThrows(IllegalArgumentException.class,
                    () -> Job2ParserStripes.createJob(conf, new Path("in"), new Path("out")),
                    "buckets=" + buckets);
        }
    }

    @Test
    void stripesCombinerCanBeDisabled() throws Exception {
        Configuration conf = localConf();
        conf.setBoolean("use.combiner", false);
        Job job = Job2ParserStripes.createJob(conf, new Path("in"), new Path("out"));
        assertNull(job.getCombinerClass());
    }

    // A two-sided trigram emits one row per half plus the r0+r1 marker; see
    // markerOnlyWhenBothHalvesPositive for the one-sided case.
    @Test
    void contributionsEmitOneRowPerHalfAndTheTwoSidedMarker() {
        List<String> emitted = new ArrayList<>();
        Job2Parser.contributions(1, 2, (key, n0, n1, t01, t10) ->
                emitted.add(key + "=" + n0 + "," + n1 + "," + t01 + "," + t10));
        assertEquals(Arrays.asList("1=1,0,2,0", "2=0,1,0,1", "3=0,0,0,0"), emitted);
    }

    @Test
    void contributionsSkipsZeroKeys() {
        List<String> emitted = new ArrayList<>();
        Job2Parser.contributions(0, 2, (key, n0, n1, t01, t10) ->
                emitted.add(key + "=" + n0 + "," + n1 + "," + t01 + "," + t10));
        assertEquals(Arrays.asList("2=0,1,0,0"), emitted);
        emitted.clear();
        Job2Parser.contributions(2, 0, (key, n0, n1, t01, t10) ->
                emitted.add(key + "=" + n0 + "," + n1 + "," + t01 + "," + t10));
        assertEquals(Arrays.asList("2=1,0,0,0"), emitted);
        emitted.clear();
        Job2Parser.contributions(0, 0, (key, n0, n1, t01, t10) -> emitted.add("x"));
        assertEquals(Arrays.asList(), emitted);
    }

    // The zero marker at r0+r1 is emitted only when both halves are positive: for a
    // one-sided trigram r0+r1 equals r0 or r1, so the marker would be a duplicate row.
    @Test
    void markerOnlyWhenBothHalvesPositive() {
        List<String> both = new ArrayList<>();
        Job2Parser.contributions(1, 2, (key, n0, n1, t01, t10) ->
                both.add(key + "=" + n0 + "," + n1 + "," + t01 + "," + t10));
        assertEquals(Arrays.asList("1=1,0,2,0", "2=0,1,0,1", "3=0,0,0,0"), both);

        for (long[] oneSided : new long[][] {{3, 0}, {0, 3}}) {
            List<String> emitted = new ArrayList<>();
            Job2Parser.contributions(oneSided[0], oneSided[1], (key, n0, n1, t01, t10) ->
                    emitted.add(key + "=" + n0 + "," + n1 + "," + t01 + "," + t10));
            assertEquals(1, emitted.size(), "one-sided " + Arrays.toString(oneSided));
        }
    }

    // The invariant behind the conditional marker: Job 3 looks every trigram up at
    // r = r0 + r1, so Job 2 must emit a row at that key for every (r0, r1) with
    // r0 + r1 > 0 -- from the half rows for one-sided trigrams, from the marker for
    // two-sided ones. Both modes must satisfy it with and without the combiner.
    @Test
    void everyLookupFrequencyHasARow() throws Exception {
        List<long[]> counts = new ArrayList<>();
        StringBuilder pairsInput = new StringBuilder();
        StringBuilder stripesInput = new StringBuilder();
        int id = 0;
        for (long r0 = 0; r0 <= 4; r0++) {
            for (long r1 = 0; r1 <= 4; r1++) {
                if (r0 + r1 == 0) {
                    continue;
                }
                String w = "w" + (id++);
                counts.add(new long[] {r0, r1});
                pairsInput.append(w).append(" x y\t").append(r0).append(',').append(r1).append('\n');
                stripesInput.append(w).append(" x\ty:").append(r0).append(':').append(r1).append('\n');
            }
        }
        for (boolean pairsMode : new boolean[] {true, false}) {
            String input = pairsMode ? pairsInput.toString() : stripesInput.toString();
            for (boolean combiner : new boolean[] {true, false}) {
                Set<Long> rows = new HashSet<>();
                for (String line : runLocal(pairsMode, combiner, input, new Job[1])) {
                    rows.add(Long.parseLong(line.split("\t")[0]));
                }
                for (long[] r : counts) {
                    assertTrue(rows.contains(r[0] + r[1]),
                            "missing row " + (r[0] + r[1]) + " for r0,r1=" + Arrays.toString(r)
                                    + " (pairs=" + pairsMode + ", combiner=" + combiner + ")");
                }
            }
        }
    }

    @Test
    void totalRIsSumOfHalves() {
        assertEquals(3L, Job2Parser.totalR(1, 2));
    }

    @Test
    void combinerCanBeDisabled() throws Exception {
        Configuration conf = localConf();
        conf.setBoolean("use.combiner", false);
        Job job = Job2ParserPairs.createJob(conf, new Path("in"), new Path("out"));
        assertNull(job.getCombinerClass());
    }

    @Test
    void createJobDoesNotMutateCallerConfiguration() throws Exception {
        Configuration conf = localConf();
        Job2ParserPairs.createJob(conf, new Path("in"), new Path("out"));
        assertNull(conf.get("mapreduce.job.name"));
    }

    // Trigram counts (r0,r1): a=(1,2) b=(1,0) c=(2,1) d=(0,2) plus a malformed line.
    // Each trigram adds key r0 -> (1,0,r1,0), key r1 -> (0,1,0,r0), and the (0,0,0,0)
    // marker at key r0+r1 only when both halves are positive:
    // a=(1,2): k1 (1,0,2,0); k2 (0,1,0,1); k3 marker
    // b=(1,0): k1 (1,0,0,0)
    // c=(2,1): k2 (1,0,1,0); k1 (0,1,0,2); k3 marker
    // d=(0,2): k2 (0,1,0,0)
    // k1 = 2,1,2,2 ; k2 = 1,2,1,1 ; k3 = 0,0,0,0
    private static final String INPUT =
            "w a a\t1,2\nw b b\t1,0\nw c c\t2,1\nw d d\t0,2\nnot a valid line\n";

    private List<String> runLocal(boolean pairs, boolean combiner, Job[] holder) throws Exception {
        return runLocal(pairs, combiner, INPUT, holder);
    }

    private List<String> runLocal(boolean pairs, boolean combiner, String input, Job[] holder) throws Exception {
        return runLocal(pairs, combiner, 1, input, holder);
    }

    private List<String> runLocal(boolean pairs, boolean combiner, int buckets, String input, Job[] holder)
            throws Exception {
        String tag = (pairs ? "p" : "s") + (combiner ? "c" : "n") + "b" + buckets
                + "-" + Integer.toHexString(input.hashCode());
        java.nio.file.Path in = tmp.resolve("in-" + tag);
        Files.createDirectories(in);
        Files.write(in.resolve("counts.txt"), input.getBytes(StandardCharsets.UTF_8));
        java.nio.file.Path out = tmp.resolve("out-" + tag);
        Configuration conf = localConf();
        conf.setBoolean("use.combiner", combiner);
        conf.setInt("job2.buckets", buckets);
        Job job = pairs
                ? Job2ParserPairs.createJob(conf, new Path(in.toUri()), new Path(out.toUri()))
                : Job2ParserStripes.createJob(conf, new Path(in.toUri()), new Path(out.toUri()));
        assertTrue(job.waitForCompletion(false));
        holder[0] = job;
        List<String> lines = new ArrayList<>();
        try (Stream<java.nio.file.Path> files = Files.list(out)) {
            for (java.nio.file.Path f : (Iterable<java.nio.file.Path>) files
                    .filter(p -> p.getFileName().toString().startsWith("part-"))::iterator) {
                lines.addAll(Files.readAllLines(f));
            }
        }
        return lines;
    }

    // Stripes-format input for the same trigram counts as INPUT (one prefix per trigram).
    private static final String STRIPES_INPUT =
            "w a\ta:1:2\nw b\tb:1:0\nw c\tc:2:1\nw d\td:0:2\nnot a valid line\n";

    @Test
    void stripesMatchesPairsWithMultipleBuckets() throws Exception {
        for (boolean combiner : new boolean[] {true, false}) {
            Job[] pairsHolder = new Job[1];
            Job[] stripesHolder = new Job[1];
            List<String> pairs = runLocal(true, combiner, pairsHolder);
            List<String> stripes = runLocal(false, combiner, 3, STRIPES_INPUT, stripesHolder);
            java.util.Collections.sort(stripes);
            assertEquals(pairs, stripes, "combiner=" + combiner);
            assertEquals(Arrays.asList("1\t2,1,2,2", "2\t1,2,1,1", "3\t0,0,0,0"), stripes);
            assertEquals(1, stripesHolder[0].getCounters()
                    .findCounter(Job2Parser.Counters.BAD_TRIGRAM_LINE).getValue());
        }
    }

    @Test
    void stripesReducerSortsByTotalWithinBucket() throws Exception {
        // Use one bucket so the reducer receives every t and must emit ascending t.
        String input = "p q\tz:0:3,y:1:0,x:1:1\n";
        Job[] holder = new Job[1];
        List<String> lines = runLocal(false, true, input, holder);
        assertEquals(Arrays.asList("1\t2,1,1,1", "2\t0,0,0,0", "3\t0,1,0,0"), lines);
    }

    @Test
    void runComputesFrequencyStatisticsInPairsMode() throws Exception {
        for (boolean combiner : new boolean[] {true, false}) {
            Job[] holder = new Job[1];
            List<String> lines = runLocal(true, combiner, holder);
            assertEquals(Arrays.asList("1\t2,1,2,2", "2\t1,2,1,1", "3\t0,0,0,0"), lines,
                    "combiner=" + combiner);
            assertEquals(1, holder[0].getCounters()
                    .findCounter(Job2Parser.Counters.BAD_TRIGRAM_LINE).getValue());
        }
    }

    @Test
    void stripesWorkedExample() throws Exception {
        String input = "the cat\tsat:1:1,ran:1:0\nthe dog\tsat:0:1\n";
        for (boolean combiner : new boolean[] {true, false}) {
            Job[] holder = new Job[1];
            List<String> lines = runLocal(false, combiner, input, holder);
            assertEquals(Arrays.asList("1\t2,2,1,1", "2\t0,0,0,0"), lines, "combiner=" + combiner);
        }
    }

    @Test
    void stripesMatchesPairsOnSameCounts() throws Exception {
        for (boolean combiner : new boolean[] {true, false}) {
            Job[] pairsHolder = new Job[1];
            Job[] stripesHolder = new Job[1];
            List<String> pairs = runLocal(true, combiner, pairsHolder);
            List<String> stripes = runLocal(false, combiner, STRIPES_INPUT, stripesHolder);
            assertEquals(pairs, stripes, "combiner=" + combiner);
            assertEquals(Arrays.asList("1\t2,1,2,2", "2\t1,2,1,1", "3\t0,0,0,0"), stripes);
            assertEquals(1, stripesHolder[0].getCounters()
                    .findCounter(Job2Parser.Counters.BAD_TRIGRAM_LINE).getValue());
        }
    }

    @Test
    void stripesRejectsExtraTrailingTabWithoutProcessingLine() throws Exception {
        Job[] holder = new Job[1];
        List<String> lines = runLocal(false, true, "p q\tsat:1:0\t\n", holder);
        assertEquals(Arrays.asList(), lines);
        assertEquals(1, holder[0].getCounters()
                .findCounter(Job2Parser.Counters.BAD_TRIGRAM_LINE).getValue());
    }

    @Test
    void stripesCountsTrailingEmptyEntryAsBadButKeepsValidEntry() throws Exception {
        Job[] holder = new Job[1];
        List<String> lines = runLocal(false, true, "p q\trat:1:0,\n", holder);
        assertEquals(Arrays.asList("1\t1,0,0,0"), lines);
        assertEquals(1, holder[0].getCounters()
                .findCounter(Job2Parser.Counters.BAD_TRIGRAM_LINE).getValue());
    }

    @Test
    void stripesCounters() throws Exception {
        String input = "p q\tsat:x:1,ran:1:0,zero:0:0,:1:2\nno tab here\n";
        Job[] holder = new Job[1];
        List<String> lines = runLocal(false, true, input, holder);
        assertEquals(Arrays.asList("1\t1,0,0,0"), lines);
        assertEquals(3, holder[0].getCounters()
                .findCounter(Job2Parser.Counters.BAD_TRIGRAM_LINE).getValue());
    }

    @Test
    void runOutputIsParsableByJob3ParamsFormat() throws Exception {
        Job[] holder = new Job[1];
        for (String line : runLocal(true, true, holder)) {
            String[] parts = line.split("\t");
            assertEquals(2, parts.length);
            Long.parseLong(parts[0]);
            assertEquals(4, parts[1].split(",").length);
        }
    }

    @Test
    void runRejectsWrongArgumentCount() throws Exception {
        assertEquals(2, ToolRunner.run(localConf(), new Job2ParserPairs(), new String[] {"only-one"}));
        assertFalse(Files.exists(tmp.resolve("only-one")));
    }
}
