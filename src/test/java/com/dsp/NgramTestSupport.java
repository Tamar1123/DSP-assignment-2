package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.util.ToolRunner;

// Helpers shared by the Job 1 tests: run a job locally and read its output.
final class NgramTestSupport {

    enum Style { PAIRS, STRIPES }

    private NgramTestSupport() {
    }

    // Runs one Job 1 variant on a text input and returns the parser (for its counters).
    static NgramParser<?> runJob(Style style, boolean combiner, Path input, Path stopwords, Path out)
            throws Exception {
        return runJob(style, combiner, "text", input, stopwords, out);
    }

    static NgramParser<?> runJob(Style style, boolean combiner, String inputFormat,
                                 Path input, Path stopwords, Path out) throws Exception {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        conf.set("input.format", inputFormat);
        conf.setBoolean("use.combiner", combiner);

        NgramParser<?> parser = style == Style.PAIRS ? new NgramParserPairs() : new NgramParserStripes();
        int rc = ToolRunner.run(conf, parser, new String[] {
                input.toUri().toString(), out.toUri().toString(), stopwords.toUri().toString()});
        assertEquals(0, rc, "job must succeed");
        return parser;
    }

    // Output as trigram -> "r0,r1". Stripe lines are expanded so both styles compare equal.
    static Map<String, String> trigramCounts(Style style, Path outDir) throws IOException {
        Map<String, String> result = new TreeMap<>();
        for (String line : readPart(outDir)) {
            String[] f = line.split("\t");
            if (style == Style.PAIRS) {
                result.put(f[0], f[1]);
                continue;
            }
            for (String entry : f[1].split(",")) {
                String[] p = entry.split(":");
                result.put(f[0] + " " + p[0], p[1] + "," + p[2]);
            }
        }
        return result;
    }

    static long rawLineCount(Path outDir) throws IOException {
        return readPart(outDir).size();
    }

    private static List<String> readPart(Path outDir) throws IOException {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        FileSystem fs = FileSystem.get(conf);
        List<String> lines = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                fs.open(new org.apache.hadoop.fs.Path(outDir.toUri().toString(), "part-r-00000")),
                StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                lines.add(line);
            }
        }
        return lines;
    }
}
