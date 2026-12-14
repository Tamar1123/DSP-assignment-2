package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
     * Hand-computed example (N = 4). Job 3 loads the r -> parameter table in each
     * trigram mapper; the parameter rows are supplied directly by this fixture (not
     * produced by Job 2), so it can cover missing, malformed and zero-denominator rows.
     *
     *   Job1:  the cat sat  1,1  -> r = 2   (no params row: MISSING_PARAMS)
     *          the cat ran  1,0  -> r = 1
     *          the dog sat  0,1  -> r = 1
     *          p q r        2,3  -> r = 5   (params row 5 is 0,0,0,0: skipped)
     *          a b d        2,2  -> r = 4   (no params row either: MISSING_PARAMS)
     *
     *   Params row 1 (1,1,1,1):
     *          P = (T01 + T10) / (N * (N0 + N1)) = (1 + 1) / (4 * (1 + 1)) = 0.25
     */
    private static final List<String> JOB1_LINES = Arrays.asList(
        "the cat sat\t1,1",
        "the cat ran\t1,0",
        "the dog sat\t0,1",
        "broken line without tab",
        "a b c\t1,x",
        "p q r\t2,3",     // t = 5 has only the zero-denominator params row: no output
        "a b d\t2,2"      // t = 4 has no params row: second MISSING_PARAMS trigger
    );

    private static final List<String> JOB2_LINES = Arrays.asList(
        "1\t1,1,1,1",
        "notanumber\t1,1,1,1",
        "2\t1,1",          // too few fields
        "3\t1,1,x,1",      // non-numeric field
        "5\t0,0,0,0"       // N0+N1 == 0: ignored (no probability)
    );

    private Job runJob() throws Exception {
        return runJob(4L);
    }

    private Job runJob(long n) throws Exception {
        return runJob(n, JOB2_LINES);
    }

    // Each list is written as its own params input file. Job 3 reads the directory
    // during mapper setup, in sorted path order, so the first duplicate row is stable.
    @SuppressWarnings("unchecked")
    private Job runJob(long n, List<String>... paramFiles) throws Exception {
        java.nio.file.Path job1Dir = Files.createDirectories(tmp.resolve("job1"));
        java.nio.file.Path job2Dir = Files.createDirectories(tmp.resolve("job2"));
        Files.write(job1Dir.resolve("part-r-00000"), JOB1_LINES, StandardCharsets.UTF_8);
        for (int i = 0; i < paramFiles.length; i++) {
            Files.write(job2Dir.resolve("part-r-0000" + i), paramFiles[i], StandardCharsets.UTF_8);
        }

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
        assertTrue(job.waitForCompletion(true));
        return job;
    }

    // All part-m-* files (Job 3 is map-only), sorted (order between trigrams is not defined)
    private List<String> readOutput() throws Exception {
        List<String> lines = new ArrayList<>();
        try (java.util.stream.Stream<java.nio.file.Path> files = Files.list(tmp.resolve("out"))) {
            for (java.nio.file.Path f : (Iterable<java.nio.file.Path>) files::iterator) {
                if (f.getFileName().toString().startsWith("part-m-")) {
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
        runJob();
        assertEquals(Arrays.asList(
            "the cat ran\t0.25",
            "the dog sat\t0.25"
        ), readOutput());
    }

    // Job 3 has no reduce phase: output is part-m-* only, with no part-r-* files.
    @Test
    void isMapOnly() throws Exception {
        Job job = runJob();
        assertEquals(0, job.getNumReduceTasks());
        try (java.util.stream.Stream<java.nio.file.Path> files = Files.list(tmp.resolve("out"))) {
            List<String> names = new ArrayList<>();
            files.forEach(f -> names.add(f.getFileName().toString()));
            assertTrue(names.stream().anyMatch(s -> s.startsWith("part-m-")), names.toString());
            assertFalse(names.stream().anyMatch(s -> s.startsWith("part-r-")), names.toString());
        }
    }

    @Test
    void countsMissingParamsAndBadLines() throws Exception {
        Job job = runJob(1);
        // Two missing r rows (r=2, r=4) and two bad trigram lines: failure counters
        // increment once per task, not once per record.
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.MISSING_PARAMS));
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.ZERO_DENOMINATOR_TRIGRAMS)); // p q r (r=5)
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.ZERO_DENOMINATOR_PARAMS)); // "5 0,0,0,0"
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.BAD_TRIGRAM_LINE)); // no tab, "1,x"
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.BAD_PARAMS_LINE));  // three bad rows
    }

    // "p q r" has r = 2+3 = 5 and the row "5 0,0,0,0" (N0+N1 = 0): the trigram is skipped,
    // produces no output, and counts as ZERO_DENOMINATOR_TRIGRAMS, not MISSING_PARAMS.
    @Test
    void skipsTrigramWhoseParamsRowIsAllZero() throws Exception {
        Job job = runJob();
        for (String line : readOutput()) {
            assertTrue(!line.startsWith("p q r"), "skipped trigram was written: " + line);
        }
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.ZERO_DENOMINATOR_TRIGRAMS));
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.ZERO_DENOMINATOR_PARAMS));
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.MISSING_PARAMS)); // both missing rows, once
    }

    // N * (N0 + N1) = (Long.MAX_VALUE / 2) * 2 overflows a long;
    // the probability must still be computed in double
    @Test
    void largeNDoesNotOverflow() throws Exception {
        long n = Long.MAX_VALUE / 2;
        runJob(n);
        double expected = 2.0 / ((double) n * 2);
        assertEquals(Arrays.asList(
            "the cat ran\t" + expected,
            "the dog sat\t" + expected
        ), readOutput());
    }

    @Test
    void stripesInputUsesTheSameMapSideParameters() throws Exception {
        java.nio.file.Path countsDir = Files.createDirectories(tmp.resolve("stripes"));
        java.nio.file.Path paramsDir = Files.createDirectories(tmp.resolve("stripe-params"));
        Files.write(countsDir.resolve("part-r-00000"), Arrays.asList(
            "the cat\tsat:1:1,ran:1:0"
        ), StandardCharsets.UTF_8);
        Files.write(paramsDir.resolve("part-r-00000"), Arrays.asList(
            "1\t1,1,1,1", "2\t1,1,1,1"
        ), StandardCharsets.UTF_8);

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        Job job = Job3_DeletedEstimation.createJob(
            conf, new Path(countsDir.toUri()), new Path(paramsDir.toUri()),
            new Path(tmp.resolve("stripe-out").toUri()), 4L, true);
        assertTrue(job.waitForCompletion(true));

        List<String> output = new ArrayList<>();
        try (java.util.stream.Stream<java.nio.file.Path> files = Files.list(tmp.resolve("stripe-out"))) {
            for (java.nio.file.Path f : (Iterable<java.nio.file.Path>) files::iterator) {
                if (f.getFileName().toString().startsWith("part-m-")) {
                    output.addAll(Files.readAllLines(f, StandardCharsets.UTF_8));
                }
            }
        }
        Collections.sort(output);
        assertEquals(Arrays.asList("the cat ran\t0.25", "the cat sat\t0.25"), output);
    }

    // Two parameter rows for the same r: the FIRST one wins (deterministic, never
    // silent last-wins) and the duplicate is counted. Sorted file paths make the
    // first row stable.
    @Test
    void duplicateParamsRowKeepsFirstValueAndCounts() throws Exception {
        Job job = runJob(4L,
            Arrays.asList("1\t2,2,4,2"),                       // first row for r = 1: P = (4 + 2) / (4 * (2 + 2)) = 0.375
            Arrays.asList("1\t1,1,1,1", "1\t9,9,9,9", "5\t0,0,0,0")); // duplicates ignored, counted once
        assertEquals(1, counter(job, Job3_DeletedEstimation.Counters.DUPLICATE_PARAMS));
        assertEquals(Arrays.asList(
            "the cat ran\t0.375",
            "the dog sat\t0.375"
        ), readOutput());
    }

    @Test
    void validateNReportsUnset() {
        assertEquals("deleted.estimation.N is not set",
                assertThrows(IllegalStateException.class,
                        () -> Job3_DeletedEstimation.validateN(-1L)).getMessage());
    }

    @Test
    void validateNReportsNonPositive() {
        assertEquals("deleted.estimation.N must be > 0, got 0",
                assertThrows(IllegalStateException.class,
                        () -> Job3_DeletedEstimation.validateN(0L)).getMessage());
        assertEquals("deleted.estimation.N must be > 0, got -5",
                assertThrows(IllegalStateException.class,
                        () -> Job3_DeletedEstimation.validateN(-5L)).getMessage());
    }
}
