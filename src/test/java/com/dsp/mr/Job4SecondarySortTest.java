package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
}