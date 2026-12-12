package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Pairs and stripes must produce identical (r0,r1) per trigram, with and without the combiner,
// and the counters must equal the sums over the output.
class NgramParserAgreementTest {

    @TempDir
    Path tmp;

    @Test
    void pairsAndStripesAgreeWithAndWithoutCombiner() throws Exception {
        String[] vocab = {"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta"};
        Random rnd = new Random(42);
        StringBuilder corpus = new StringBuilder();
        for (int i = 0; i < 600; i++) {
            if (i % 50 == 0) {
                corpus.append("malformed line\t1990\n"); // skipped
                continue;
            }
            corpus.append(vocab[rnd.nextInt(vocab.length)]).append(' ')
                  .append(vocab[rnd.nextInt(vocab.length)]).append(' ')
                  .append(vocab[rnd.nextInt(vocab.length)])
                  .append("\t").append(1900 + rnd.nextInt(120))
                  .append("\t").append(1 + rnd.nextInt(20)).append("\t1\t1\n");
        }
        Path input = tmp.resolve("corpus.txt");
        Files.write(input, corpus.toString().getBytes(StandardCharsets.UTF_8));
        Path stopwords = tmp.resolve("stop.txt");
        Files.write(stopwords, "beta\n".getBytes(StandardCharsets.UTF_8));

        Map<String, String> reference = null;
        long referenceN0 = -1;
        long referenceN1 = -1;
        for (NgramTestSupport.Style style : NgramTestSupport.Style.values()) {
            for (boolean combiner : new boolean[] {true, false}) {
                String tag = style + "-" + combiner;
                Path out = tmp.resolve("out-" + tag);
                NgramParser<?> parser = NgramTestSupport.runJob(style, combiner, input, stopwords, out);
                Map<String, String> counts = NgramTestSupport.trigramCounts(style, out);

                if (reference == null) {
                    reference = counts;
                    referenceN0 = parser.counter(NgramParser.Counters.TOTAL_N0);
                    referenceN1 = parser.counter(NgramParser.Counters.TOTAL_N1);
                    long n0 = 0;
                    long n1 = 0;
                    for (String value : counts.values()) {
                        String[] r = value.split(",");
                        n0 += Long.parseLong(r[0]);
                        n1 += Long.parseLong(r[1]);
                    }
                    assertEquals(n0, referenceN0, "N0 must equal the sum of r0 over the output");
                    assertEquals(n1, referenceN1, "N1 must equal the sum of r1 over the output");
                }
                assertEquals(reference, counts, tag + " differs from the reference output");
                assertEquals(referenceN0, parser.counter(NgramParser.Counters.TOTAL_N0), tag + " N0");
                assertEquals(referenceN1, parser.counter(NgramParser.Counters.TOTAL_N1), tag + " N1");
            }
        }
    }
}
