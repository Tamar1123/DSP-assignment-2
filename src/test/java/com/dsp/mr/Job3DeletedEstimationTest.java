package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Job3DeletedEstimationTest {

    @TempDir
    java.nio.file.Path tmp;

    /*
     * Hand-computed example (r = r0 + r1, N = 4):
     *
     *   Job1:  the cat sat  1,1  -> r = 2
     *          the cat ran  1,0  -> r = 1
     *          the dog sat  0,1  -> r = 1
     *
     *   Job2 (by half-counts):
     *          r=0: N0=1 {dog sat}, N1=1 {cat ran}, T01=1, T10=1
     *          r=1: N0=2 {cat sat, cat ran}, N1=2 {cat sat, dog sat}, T01=1, T10=1
     *          (no row for r=2 -> "the cat sat" has no parameters)
     *
     *   r=1:  P = (1 + 1) / (4 * (2 + 2)) = 0.125
     */
    private static final List<String> JOB1_LINES = Arrays.asList(
        "the cat sat\t1,1",
        "the cat ran\t1,0",
        "the dog sat\t0,1",
        "broken line without tab",
        "a b c\t1,x"
    );

    private static final List<String> JOB2_LINES = Arrays.asList(
        "0\t1,1,1,1",
        "1\t2,2,1,1",
        "notanumber\t1,1,1,1",
        "2\t1,1",          // too few fields
        "3\t1,1,x,1"       // non-numeric field
    );

    private Job runJob(int reducers) throws Exception {
        return runJob(reducers, 4L);
    }

    private Job runJob(int reducers, long n) throws Exception {
        java.nio.file.Path job1Dir = Files.createDirectories(tmp.resolve("job1"));
        java.nio.file.Path job2Dir = Files.createDirectories(tmp.resolve("job2"));
        Files.write(job1Dir.resolve("part-r-00000"), JOB1_LINES, StandardCharsets.UTF_8);
        Files.write(job2Dir.resolve("part-r-00000"), JOB2_LINES, StandardCharsets.UTF_8);

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");

        Job job = Job3_DeletedEstimation.createJob(
            conf,
            new Path(job1Dir.toUri()),
            new Path(job2Dir.toUri()),
            new Path(tmp.resolve("out").toUri()),
            n
        );
        job.setNumReduceTasks(reducers);
        assertTrue(job.waitForCompletion(true));
        return job;
    }

    // All part-r-* files, sorted (order between trigrams of the same r is not defined)
    private List<String> readOutput() throws Exception {
        List<String> lines = new ArrayList<>();
        try (java.util.stream.Stream<java.nio.file.Path> files = Files.list(tmp.resolve("out"))) {
            for (java.nio.file.Path f : (Iterable<java.nio.file.Path>) files::iterator) {
                if (f.getFileName().toString().startsWith("part-r-")) {
                    lines.addAll(Files.readAllLines(f, StandardCharsets.UTF_8));
                }
            }
        }
        Collections.sort(lines);
        return lines;
    }

    private long counter(Job job, Job3_DeletedEstimation.Counters c) throws Exception {
        return job.getCounters().findCounter(c).getValue();
    }

    @Test
    void computesHandCalculatedProbabilities() throws Exception {
        runJob(1);
        assertEquals(Arrays.asList(
            "the cat ran\t0.125",
            "the dog sat\t0.125"
        ), readOutput());
    }

    @Test
    void countsMissingParamsAndBadLines() throws Exception {
        Job job = runJob(1);
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.MISSING_PARAMS));   // the cat sat (r=2)
        assertEquals(2, counter(job, Job3_DeletedEstimation.Counters.BAD_TRIGRAM_LINE)); // no tab, "1,x"
        assertEquals(3, counter(job, Job3_DeletedEstimation.Counters.BAD_PARAMS_LINE));  // "notanumber", "1,1", "1,1,x,1"
    }

    // N * (N_r^0 + N_r^1) = 4 * (Long.MAX_VALUE / 2) overflows a long;
    // the probability must still be computed in double
    @Test
    void largeNDoesNotOverflow() throws Exception {
        long n = Long.MAX_VALUE / 2;
        runJob(1, n);
        double expected = 2.0 / ((double) n * 4);
        assertEquals(Arrays.asList(
            "the cat ran\t" + expected,
            "the dog sat\t" + expected
        ), readOutput());
    }

    // With several reducers, the partitioner + grouping comparator must still
    // bring each parameter row together with its trigrams
    @Test
    void sameResultWithSeveralReducers() throws Exception {
        runJob(3);
        assertEquals(Arrays.asList(
            "the cat ran\t0.125",
            "the dog sat\t0.125"
        ), readOutput());
    }
}
