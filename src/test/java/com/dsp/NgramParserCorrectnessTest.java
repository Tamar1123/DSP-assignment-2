package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NgramParserCorrectnessTest {

    @TempDir
    Path tmp;

    // Stop list is read from the file passed to the job (not from the working directory).
    // Lines: "apple banana cherry" and "apple BANANA dog" are dropped (banana is a stop word,
    // matched case-insensitively); "the" is NOT in this list, so "the apple dog" is kept.
    // Retained lines alternate Part 0, Part 1: "the apple dog" -> part 0, "big red dog" -> part 1.
    @Test
    void stopWordsComeFromTheGivenFileCaseInsensitively() throws Exception {
        Path input = tmp.resolve("sample.txt");
        Files.write(input, String.join("\n",
                "apple banana cherry\t1990\t10\t5\t2",
                "apple BANANA dog\t1990\t6\t1\t1",
                "the apple dog\t1990\t7\t1\t1",
                "big red dog\t2000\t3\t1\t1").getBytes(StandardCharsets.UTF_8));
        Path stopwords = tmp.resolve("stop.txt");
        Files.write(stopwords, "banana\r\n".getBytes(StandardCharsets.UTF_8));

        Map<String, String> expected = new TreeMap<>();
        // Part is a hash of (ngram, year): big red dog (2000) -> Part 0, the apple dog (1990) -> Part 1
        expected.put("big red dog", "3,0");
        expected.put("the apple dog", "0,7");

        for (NgramTestSupport.Style style : NgramTestSupport.Style.values()) {
            Path out = tmp.resolve("out-" + style);
            NgramParser<?> parser = NgramTestSupport.runJob(style, true, input, stopwords, out);
            assertEquals(expected, NgramTestSupport.trigramCounts(style, out), style + " output");
            assertEquals(3, parser.counter(NgramParser.Counters.TOTAL_N0), style + " N0");
            assertEquals(7, parser.counter(NgramParser.Counters.TOTAL_N1), style + " N1");
        }
    }

    // Lines that are not valid trigram records are skipped; only the valid line survives.
    @Test
    void malformedLinesAreSkipped() throws Exception {
        Path input = tmp.resolve("malformed.txt");
        Files.write(input, String.join("\n",
                "a b\t1990\t3\t1\t1",          // two words
                "a b c d\t1990\t3\t1\t1",      // four words
                "a b c\t1990",                   // too few fields
                "a b c\t1990\tx\t1\t1",        // count not an integer
                "a b c\t1990\t0\t1\t1",        // zero count
                "a b c\t1990\t-4\t1\t1",       // negative count
                "a1 b c\t1990\t3\t1\t1",       // not alphabetic
                "a b c\t1990\t5\t1\t1"         // the only valid line
        ).getBytes(StandardCharsets.UTF_8));
        Path stopwords = tmp.resolve("stop.txt");
        Files.write(stopwords, "zzz\n".getBytes(StandardCharsets.UTF_8));

        Map<String, String> expected = new TreeMap<>();
        expected.put("a b c", "5,0");
        for (NgramTestSupport.Style style : NgramTestSupport.Style.values()) {
            Path out = tmp.resolve("malformed-" + style);
            NgramTestSupport.runJob(style, true, input, stopwords, out);
            assertEquals(expected, NgramTestSupport.trigramCounts(style, out), style + " output");
        }
    }

    // Production input is a SequenceFile (LongWritable offset, Text line); the same
    // records as the text input must give the same output.
    @Test
    void sequenceFileInputMatchesTextInput() throws Exception {
        String[] lines = {
                "coffee black strong\t1990\t10\t5\t2",
                "coffee black strong\t1991\t4\t1\t1",
                "coffee black hot\t1990\t3\t1\t1",
                "work table green\t1992\t7\t3\t2",
        };
        Path text = tmp.resolve("corpus.txt");
        Files.write(text, String.join("\n", lines).getBytes(StandardCharsets.UTF_8));

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        Path seq = tmp.resolve("corpus.seq");
        try (SequenceFile.Writer writer = SequenceFile.createWriter(conf,
                SequenceFile.Writer.file(new org.apache.hadoop.fs.Path(seq.toUri())),
                SequenceFile.Writer.keyClass(LongWritable.class),
                SequenceFile.Writer.valueClass(Text.class))) {
            long offset = 0;
            for (String line : lines) {
                writer.append(new LongWritable(offset++), new Text(line));
            }
        }
        Path stopwords = tmp.resolve("stop.txt");
        Files.write(stopwords, "zzz\n".getBytes(StandardCharsets.UTF_8));

        for (NgramTestSupport.Style style : NgramTestSupport.Style.values()) {
            Path fromText = tmp.resolve("text-" + style);
            Path fromSeq = tmp.resolve("seq-" + style);
            NgramTestSupport.runJob(style, true, "text", text, stopwords, fromText);
            NgramTestSupport.runJob(style, true, "sequence", seq, stopwords, fromSeq);
            assertEquals(NgramTestSupport.trigramCounts(style, fromText),
                    NgramTestSupport.trigramCounts(style, fromSeq), style + " sequence vs text");
        }
    }
}
