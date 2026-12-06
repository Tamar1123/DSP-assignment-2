package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NgramParserPairsTest {

    @TempDir
    java.nio.file.Path tmp;

    @Test
    void partitionIsInRange() {
        // Some keys have a negative hashCode; the partition must still be 0..n-1.
        NgramParserPairs.PartitionerClass partitioner = new NgramParserPairs.PartitionerClass();
        for (int i = 0; i < 200; i++) {
            Text key = new Text("w" + i + " b c");
            for (int n : new int[] {1, 2, 3, 7}) {
                int p = partitioner.getPartition(key, new Text("0:1"), n);
                assertTrue(p >= 0 && p < n, "partition " + p + " out of range for n=" + n);
            }
        }
    }

    @Test
    void countsWithAndWithoutCombiner() throws Exception {
        java.nio.file.Path input = tmp.resolve("sample.txt");
        Files.write(input, String.join("\n",
                "apple banana cherry\t1990\t10\t5\t2",   // section 0
                "apple banana cherry\t1991\t4\t1\t1",    // section 1
                "the apple dog\t1990\t7\t1\t1",          // stop word: dropped
                "big red dog\t2000\t3\t1\t1",            // section 0
                "bad line\t1990\t1",                     // malformed
                "a1 b c\t1990\t5"                        // not alphabetic
        ).getBytes(StandardCharsets.UTF_8));
        java.nio.file.Path stopwords = tmp.resolve("stop.txt");
        Files.write(stopwords, "the\nof\n".getBytes(StandardCharsets.UTF_8));

        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("apple banana cherry", "10,4");
        expected.put("big red dog", "3,0");

        assertEquals(expected, run(input, stopwords, true, "with"));
        assertEquals(expected, run(input, stopwords, false, "without"));
    }

    private Map<String, String> run(java.nio.file.Path input, java.nio.file.Path stopwords,
                                    boolean combiner, String tag) throws Exception {
        java.nio.file.Path out = tmp.resolve("out-" + tag);
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        conf.set("input.format", "text");
        conf.setBoolean("use.combiner", combiner);

        int rc = ToolRunner.run(conf, new NgramParserPairs(), new String[] {
                input.toUri().toString(), out.toUri().toString(), stopwords.toUri().toString()});
        assertEquals(0, rc, "job must succeed");
        return readOutput(out);
    }

    private static Map<String, String> readOutput(java.nio.file.Path outDir) throws IOException {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        FileSystem fs = FileSystem.get(conf);
        Map<String, String> result = new LinkedHashMap<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                fs.open(new Path(outDir.toUri().toString(), "part-r-00000")), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                String[] f = line.split("\t");
                result.put(f[0], f[1]);
            }
        }
        return result;
    }
}
