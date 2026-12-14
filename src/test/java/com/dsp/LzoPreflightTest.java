package com.dsp;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LzoPreflightTest {

    @TempDir
    java.nio.file.Path tmp;

    // The corpus layout Job 1 reads is a SequenceFile of <LongWritable, Text>; the
    // preflight must report those classes and read one record.
    @Test
    void reportsCorpusSequenceFileClassesAndFirstRecord() throws Exception {
        java.nio.file.Path file = tmp.resolve("corpus.seq");
        Configuration conf = new Configuration(false);
        conf.set("fs.defaultFS", "file:///");
        try (SequenceFile.Writer writer = SequenceFile.createWriter(conf,
                SequenceFile.Writer.file(new Path(file.toUri())),
                SequenceFile.Writer.keyClass(LongWritable.class),
                SequenceFile.Writer.valueClass(Text.class))) {
            writer.append(new LongWritable(7L), new Text("w1 w2 w3\t2000\t1\t1\t1"));
        }

        String output = runPreflight(file);

        assertTrue(output.contains("key class:   " + LongWritable.class.getName()), output);
        assertTrue(output.contains("value class: " + Text.class.getName()), output);
        assertTrue(output.contains("first key:   7"), output);
        assertTrue(output.contains("first value: w1 w2 w3"), output);
    }

    private static String runPreflight(java.nio.file.Path file) throws Exception {
        PrintStream original = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8.name()));
            LzoPreflight.main(new String[] {file.toUri().toString()});
        } finally {
            System.setOut(original);
        }
        return captured.toString(StandardCharsets.UTF_8.name());
    }
}
