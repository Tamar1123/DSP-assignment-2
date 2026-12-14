package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Job4SecondarySortTest {

    @TempDir
    java.nio.file.Path tmp;

    @Test
    void sortsByBigramAscThenProbabilityDesc() throws Exception {
        java.nio.file.Path inputFile = tmp.resolve("input.txt");
        java.nio.file.Path outputDir = tmp.resolve("out");

        String input = String.join("\n",
            "banana apple cat\t0.5",
            "apple banana dog\t0.2",
            "apple banana cat\t0.8",
            "apple banana ant\t0.8"
        ) + "\n";
        Files.write(inputFile, input.getBytes(StandardCharsets.UTF_8));

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");

        Job job = Job4_SecondarySort.createJob(
            conf,
            new Path(inputFile.toUri()),
            new Path(outputDir.toUri())
        );
        assertTrue(job.waitForCompletion(true));

        List<String> lines = Files.readAllLines(
            outputDir.resolve("part-r-00000"),
            StandardCharsets.UTF_8
        );
        assertEquals(Arrays.asList(
            "apple banana ant\t0.4444444444444445",
            "apple banana cat\t0.4444444444444445",
            "apple banana dog\t0.11111111111111112",
            "banana apple cat\t1"
        ), lines);
    }

    // ---------- pairs vs. stripes ----------

    // 4 valid lines + 3 malformed ones (one per counter)
    private static final List<String> MIXED_INPUT = Arrays.asList(
        "banana apple cat\t0.5",
        "apple banana dog\t0.2",
        "apple banana cat\t0.8",
        "apple banana ant\t0.8",
        "bad line no tab",
        "two words\t0.3",
        "a b c\tnotanumber"
    );

    private static final List<String> EXPECTED = Arrays.asList(
        "apple banana ant\t0.4444444444444445",
        "apple banana cat\t0.4444444444444445",
        "apple banana dog\t0.11111111111111112",
        "banana apple cat\t1"
    );

    // Runs Job4 with the given impl.style; output goes to tmp/out-<impl>
    private Job runJob(String impl) throws Exception {
        java.nio.file.Path inputFile = tmp.resolve("input-" + impl + ".txt");
        Files.write(inputFile, MIXED_INPUT, StandardCharsets.UTF_8);

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        conf.set(Job4_SecondarySort.IMPL_KEY, impl);

        Job job = Job4_SecondarySort.createJob(
            conf,
            new Path(inputFile.toUri()),
            new Path(tmp.resolve("out-" + impl).toUri())
        );
        assertTrue(job.waitForCompletion(true));
        return job;
    }

    private List<String> outputOf(String impl) throws Exception {
        return Files.readAllLines(
            tmp.resolve("out-" + impl).resolve("part-r-00000"),
            StandardCharsets.UTF_8
        );
    }

    private long counter(Job job, Job4_SecondarySort.Counters c) throws Exception {
        return job.getCounters().findCounter(c).getValue();
    }

    @Test
    void pairsAndStripesProduceSameSortedOutput() throws Exception {
        runJob(Job4_SecondarySort.IMPL_PAIRS);
        runJob(Job4_SecondarySort.IMPL_STRIPES);

        assertEquals(EXPECTED, outputOf(Job4_SecondarySort.IMPL_PAIRS));
        assertEquals(EXPECTED, outputOf(Job4_SecondarySort.IMPL_STRIPES));
    }

    @Test
    void malformedLinesAreCountedInBothModes() throws Exception {
        for (String impl : Arrays.asList(Job4_SecondarySort.IMPL_PAIRS, Job4_SecondarySort.IMPL_STRIPES)) {
            Job job = runJob(impl);
            assertEquals(1, counter(job, Job4_SecondarySort.Counters.NON_ONE_TAB), impl);
            assertEquals(1, counter(job, Job4_SecondarySort.Counters.NON_THREE_WORDS), impl);
            assertEquals(1, counter(job, Job4_SecondarySort.Counters.NON_VALID_PROB), impl);
        }
    }

    // Job3 writes DoubleWritable, so tiny probabilities arrive as "1.5E-9". Both lines
    // share the prefix "x y", so they normalize together: 3.0E-7/(3.0E-7+1.5E-9) etc.
    @Test
    void scientificNotationIsParsedAndSortedInBothModes() throws Exception {
        java.nio.file.Path inputFile = tmp.resolve("sci.txt");
        Files.write(inputFile, Arrays.asList(
            "x y z\t1.5E-9",
            "x y w\t3.0E-7"
        ), StandardCharsets.UTF_8);

        for (String impl : Arrays.asList(Job4_SecondarySort.IMPL_PAIRS, Job4_SecondarySort.IMPL_STRIPES)) {
            Configuration conf = new Configuration();
            conf.set("mapreduce.framework.name", "local");
            conf.set("fs.defaultFS", "file:///");
            conf.set(Job4_SecondarySort.IMPL_KEY, impl);
            java.nio.file.Path out = tmp.resolve("sci-out-" + impl);

            Job job = Job4_SecondarySort.createJob(conf, new Path(inputFile.toUri()), new Path(out.toUri()));
            assertTrue(job.waitForCompletion(true));

            assertEquals(Arrays.asList(
                "x y w\t0.9950248756218906",
                "x y z\t0.004975124378109453"
            ), Files.readAllLines(out.resolve("part-r-00000"), StandardCharsets.UTF_8), impl);
        }
    }

    // Pairs-mode normalization: joints 0.1 and 0.3 for the same prefix -> 0.25/0.75,
    // order preserved (the higher joint is emitted first). Stripes agrees.
    @Test
    void pairsNormalizesJointToConditionalWithOrderPreserved() throws Exception {
        java.nio.file.Path inputFile = tmp.resolve("norm.txt");
        Files.write(inputFile, Arrays.asList(
            "a b c\t0.1",
            "a b d\t0.3"
        ), StandardCharsets.UTF_8);

        List<String> pairsOutput = null;
        List<String> stripesOutput = null;
        for (String impl : Arrays.asList(Job4_SecondarySort.IMPL_PAIRS, Job4_SecondarySort.IMPL_STRIPES)) {
            Configuration conf = new Configuration();
            conf.set("mapreduce.framework.name", "local");
            conf.set("fs.defaultFS", "file:///");
            conf.set(Job4_SecondarySort.IMPL_KEY, impl);
            java.nio.file.Path out = tmp.resolve("norm-out-" + impl);

            Job job = Job4_SecondarySort.createJob(conf, new Path(inputFile.toUri()), new Path(out.toUri()));
            assertTrue(job.waitForCompletion(true));
            List<String> lines = Files.readAllLines(out.resolve("part-r-00000"), StandardCharsets.UTF_8);
            if (Job4_SecondarySort.IMPL_PAIRS.equals(impl)) {
                pairsOutput = lines;
            } else {
                stripesOutput = lines;
            }
        }

        List<String> expectedKeys = Arrays.asList("a b d", "a b c");
        for (List<String> output : Arrays.asList(pairsOutput, stripesOutput)) {
            List<String> keys = new ArrayList<>();
            List<Double> probs = new ArrayList<>();
            for (String line : output) {
                String[] fields = line.split("\t");
                keys.add(fields[0]);
                probs.add(Double.parseDouble(fields[1]));
            }
            assertEquals(expectedKeys, keys);
            assertEquals(0.75, probs.get(0), 1e-12);
            assertEquals(0.25, probs.get(1), 1e-12);
        }
    }

    // Every prefix's emitted conditional probabilities must sum to 1 (within tolerance)
    // in both modes.
    @Test
    void perPrefixProbabilitiesSumToOneInBothModes() throws Exception {
        for (String impl : Arrays.asList(Job4_SecondarySort.IMPL_PAIRS, Job4_SecondarySort.IMPL_STRIPES)) {
            runJob(impl);
            java.util.Map<String, Double> sums = new java.util.TreeMap<>();
            for (String line : outputOf(impl)) {
                String[] fields = line.split("\t");
                String prefix = fields[0].substring(0, fields[0].lastIndexOf(' '));
                sums.merge(prefix, Double.parseDouble(fields[1]), Double::sum);
            }
            assertEquals(new java.util.HashSet<>(java.util.Arrays.asList("apple banana", "banana apple")),
                sums.keySet(), impl);
            for (java.util.Map.Entry<String, Double> e : sums.entrySet()) {
                assertEquals(1.0, e.getValue(), 1e-9, impl + " prefix " + e.getKey());
            }
        }
    }

    // A prefix whose joints sum to 0 emits nothing and bumps ZERO_PREFIX_SUM.
    @Test
    void zeroSumPrefixIsSkippedAndCountedInBothModes() throws Exception {
        java.nio.file.Path inputFile = tmp.resolve("zero.txt");
        Files.write(inputFile, Arrays.asList(
            "a b c\t0.0",
            "x y z\t0.4"
        ), StandardCharsets.UTF_8);

        for (String impl : Arrays.asList(Job4_SecondarySort.IMPL_PAIRS, Job4_SecondarySort.IMPL_STRIPES)) {
            Configuration conf = new Configuration();
            conf.set("mapreduce.framework.name", "local");
            conf.set("fs.defaultFS", "file:///");
            conf.set(Job4_SecondarySort.IMPL_KEY, impl);
            java.nio.file.Path out = tmp.resolve("zero-out-" + impl);

            Job job = Job4_SecondarySort.createJob(conf, new Path(inputFile.toUri()), new Path(out.toUri()));
            assertTrue(job.waitForCompletion(true));

            assertEquals(1, counter(job, Job4_SecondarySort.Counters.ZERO_PREFIX_SUM), impl);
            assertEquals(Arrays.asList("x y z\t1"),
                Files.readAllLines(out.resolve("part-r-00000"), StandardCharsets.UTF_8), impl);
        }
    }

    // Final output is plain decimal text in both modes: no exponent notation, and zero
    // is written as "0" (not "0.0").
    @Test
    void finalOutputIsPlainDecimalInBothModes() throws Exception {
        java.nio.file.Path inputFile = tmp.resolve("plain.txt");
        Files.write(inputFile, Arrays.asList(
            "a b c\t0.0",          // 0 / 0.5 -> "0"
            "a b d\t0.5",          // 0.5 / 0.5 -> "1"
            "x y e\t0.6",          // 0.6 / 1.0 -> "0.6"
            "x y f\t0.4",
            "p q g\t1.0E-9",       // 1e-9 / 1.0 -> plain decimal, no "E"
            "p q h\t0.999999999",
            "m n i\t0.25",         // normalization -> "0.25" / "0.75"
            "m n j\t0.75"
        ), StandardCharsets.UTF_8);

        List<String> expected = Arrays.asList(
            "a b d\t1",
            "a b c\t0",
            "m n j\t0.75",
            "m n i\t0.25",
            "p q h\t0.999999999",
            "p q g\t0.000000001",
            "x y e\t0.6",
            "x y f\t0.4"
        );

        for (String impl : Arrays.asList(Job4_SecondarySort.IMPL_PAIRS, Job4_SecondarySort.IMPL_STRIPES)) {
            Configuration conf = new Configuration();
            conf.set("mapreduce.framework.name", "local");
            conf.set("fs.defaultFS", "file:///");
            conf.set(Job4_SecondarySort.IMPL_KEY, impl);
            java.nio.file.Path out = tmp.resolve("plain-out-" + impl);

            Job job = Job4_SecondarySort.createJob(conf, new Path(inputFile.toUri()), new Path(out.toUri()));
            assertTrue(job.waitForCompletion(true));
            assertEquals(expected, Files.readAllLines(out.resolve("part-r-00000"), StandardCharsets.UTF_8), impl);
        }
    }

    // Order inversion: all trigrams of a prefix share one marker key, so the combiner
    // emits one marker per prefix plus the real records, and the final output is unchanged.
    @Test
    void combinerCollapsesMarkersPerPrefixWithoutChangingOutput() throws Exception {
        java.nio.file.Path inputFile = tmp.resolve("combiner.txt");
        // Binary-exact probabilities keep the marker sums exact.
        Files.write(inputFile, Arrays.asList(
            "a b c\t0.5",
            "a b d\t0.25",
            "a b e\t0.125",
            "a b f\t0.125",
            "c d x\t0.25",
            "c d y\t0.75"
        ), StandardCharsets.UTF_8);

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        java.nio.file.Path out = tmp.resolve("combiner-out");

        Job job = Job4_SecondarySort.createJob(conf, new Path(inputFile.toUri()), new Path(out.toUri()));
        assertTrue(job.waitForCompletion(true));

        // 6 trigrams -> 12 map records; the combiner keeps 2 markers (one per prefix) + 6 reals.
        assertEquals(12, job.getCounters().findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue());
        assertEquals(12, job.getCounters().findCounter(TaskCounter.COMBINE_INPUT_RECORDS).getValue());
        assertEquals(8, job.getCounters().findCounter(TaskCounter.COMBINE_OUTPUT_RECORDS).getValue());
        assertEquals(Arrays.asList(
            "a b c\t0.5",
            "a b d\t0.25",
            "a b e\t0.125",
            "a b f\t0.125",
            "c d y\t0.75",
            "c d x\t0.25"
        ), Files.readAllLines(out.resolve("part-r-00000"), StandardCharsets.UTF_8));
    }

    // NaN/Infinity parse as doubles but cannot be normalized or summed, and a negative
    // probability is impossible; all three are dropped and counted like malformed values.
    @Test
    void nonFiniteAndNegativeProbabilitiesAreDroppedInBothModes() throws Exception {
        java.nio.file.Path inputFile = tmp.resolve("nonfinite.txt");
        Files.write(inputFile, Arrays.asList(
            "a b c\tNaN",
            "a b d\tInfinity",
            "a b e\t-Infinity",
            "a b f\t-0.5",
            "a b g\t0.5"
        ), StandardCharsets.UTF_8);

        for (String impl : Arrays.asList(Job4_SecondarySort.IMPL_PAIRS, Job4_SecondarySort.IMPL_STRIPES)) {
            Configuration conf = new Configuration();
            conf.set("mapreduce.framework.name", "local");
            conf.set("fs.defaultFS", "file:///");
            conf.set(Job4_SecondarySort.IMPL_KEY, impl);
            java.nio.file.Path out = tmp.resolve("nonfinite-out-" + impl);

            Job job = Job4_SecondarySort.createJob(conf, new Path(inputFile.toUri()), new Path(out.toUri()));
            assertTrue(job.waitForCompletion(true));

            assertEquals(4, counter(job, Job4_SecondarySort.Counters.NON_VALID_PROB), impl);
            assertEquals(Arrays.asList("a b g\t1"),
                Files.readAllLines(out.resolve("part-r-00000"), StandardCharsets.UTF_8), impl);
        }
    }

    @Test
    void unknownImplStyleIsRejected() {
        Configuration conf = new Configuration();
        conf.set(Job4_SecondarySort.IMPL_KEY, "banana");
        assertThrows(IllegalArgumentException.class, () ->
            Job4_SecondarySort.createJob(conf, new Path("in"), new Path("out")));
    }
}