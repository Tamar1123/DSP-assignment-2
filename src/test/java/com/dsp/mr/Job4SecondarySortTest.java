package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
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
            "apple banana ant\t0.8",
            "apple banana cat\t0.8",
            "apple banana dog\t0.2",
            "banana apple cat\t0.5"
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
        "apple banana ant\t0.8",
        "apple banana cat\t0.8",
        "apple banana dog\t0.2",
        "banana apple cat\t0.5"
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

    // Job3 writes DoubleWritable, so tiny probabilities arrive as "1.5E-9"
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
                "x y w\t3.0E-7",
                "x y z\t1.5E-9"
            ), Files.readAllLines(out.resolve("part-r-00000"), StandardCharsets.UTF_8), impl);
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