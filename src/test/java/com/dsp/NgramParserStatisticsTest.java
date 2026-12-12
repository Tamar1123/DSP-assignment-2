package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Report statistics (assignment R8): mapper->reducer records, distinct keys, with and
// without the combiner. The input is fixed so every expected number is counted by hand.
class NgramParserStatisticsTest {

    @TempDir
    Path tmp;

    // 5 valid lines, 4 distinct trigrams, 3 distinct prefixes.
    private static final String[] LINES = {
            "alpha beta gamma\t1990\t1\t1\t1",
            "alpha beta gamma\t1991\t2\t1\t1",
            "alpha beta delta\t1990\t3\t1\t1",
            "beta gamma delta\t1990\t4\t1\t1",
            "gamma delta alpha\t1990\t5\t1\t1",
            "malformed\t1990",
    };
    private static final long RETAINED_LINES = 5;
    private static final long DISTINCT_TRIGRAMS = 4;
    private static final long DISTINCT_PREFIXES = 3;
    private static final long PAIRS_COMBINED_RECORDS = 5;

    @Test
    void recordAndKeyStatistics() throws Exception {
        Path input = tmp.resolve("stats.txt");
        Files.write(input, String.join("\n", LINES).getBytes(StandardCharsets.UTF_8));
        Path stopwords = tmp.resolve("stop.txt");
        Files.write(stopwords, "zzz\n".getBytes(StandardCharsets.UTF_8));

        for (NgramTestSupport.Style style : NgramTestSupport.Style.values()) {
            long distinctKeys = style == NgramTestSupport.Style.PAIRS ? DISTINCT_TRIGRAMS : DISTINCT_PREFIXES;
            // Pairs' combiner emits one record per (key, part) with a non-zero sum; "alpha beta gamma"
            // occurs in both parts, so it yields two records. Stripes' combiner emits one per prefix.
            long combinedRecords = style == NgramTestSupport.Style.PAIRS ? PAIRS_COMBINED_RECORDS : distinctKeys;

            // Without local aggregation: every retained line is one record to the reducers.
            Path outOff = tmp.resolve("off-" + style);
            NgramParser<?> off = NgramTestSupport.runJob(style, false, input, stopwords, outOff);
            assertEquals(RETAINED_LINES, off.taskCounter(TaskCounter.MAP_OUTPUT_RECORDS), style + " map out");
            assertEquals(0, off.taskCounter(TaskCounter.COMBINE_INPUT_RECORDS), style + " combine in (off)");
            assertEquals(RETAINED_LINES, off.taskCounter(TaskCounter.REDUCE_INPUT_RECORDS), style + " reduce in (off)");
            assertEquals(distinctKeys, off.taskCounter(TaskCounter.REDUCE_INPUT_GROUPS), style + " keys (off)");
            assertEquals(distinctKeys, lineCount(outOff), style + " output lines");

            // With local aggregation: the combiner sees every record and collapses each key.
            Path outOn = tmp.resolve("on-" + style);
            NgramParser<?> on = NgramTestSupport.runJob(style, true, input, stopwords, outOn);
            assertEquals(RETAINED_LINES, on.taskCounter(TaskCounter.MAP_OUTPUT_RECORDS), style + " map out (on)");
            assertEquals(RETAINED_LINES, on.taskCounter(TaskCounter.COMBINE_INPUT_RECORDS), style + " combine in");
            assertEquals(combinedRecords, on.taskCounter(TaskCounter.COMBINE_OUTPUT_RECORDS), style + " combine out");
            assertEquals(combinedRecords, on.taskCounter(TaskCounter.REDUCE_INPUT_RECORDS), style + " reduce in (on)");
            assertEquals(distinctKeys, on.taskCounter(TaskCounter.REDUCE_INPUT_GROUPS), style + " keys (on)");

            // Same output either way.
            assertEquals(NgramTestSupport.trigramCounts(style, outOff),
                    NgramTestSupport.trigramCounts(style, outOn), style + " output with/without combiner");
        }
    }

    private static long lineCount(Path outDir) throws Exception {
        return NgramTestSupport.rawLineCount(outDir);
    }
}
