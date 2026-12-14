package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.dsp.mr.Job4_SecondarySort;

// End-to-end: Pipeline (Job 1 -> Job 2 -> Job 3 -> Job 4) on a small corpus whose
// P_del values are computed by hand. Runs in-process (LocalJobRunner); never touches AWS.
//
// Input lines are "ngram<TAB>year<TAB>occurrences<TAB>pages<TAB>books". Each line goes to
// Part 0 or Part 1 by (ngram + "\t" + year).hashCode() & 1 (NgramParser). Those parts are
// fixed by the fixture below:
//
//   line                          occ  part  effect
//   big red ball  1990             2    0    r0 of "big red ball"
//   big red ball  1991             1    1    r1 of "big red ball"
//   big red ball  1992             0    0    zero count: dropped
//   big red dog   1990             3    1    r1 of "big red dog"
//   big red dog   2000             1    0    r0 of "big red dog"
//   big red car   1992             1    1    r1 only: r0 = 0
//   big red fox   2000             2    1    r1 only: r0 = 0
//   blue sky high 1990             1    1    r1 of "blue sky high"
//   blue sky high 2000             1    0    r0 of "blue sky high"
//   blue sky low  1990             4    1    r1 of "blue sky low"
//   blue sky low  1991             2    0    r0 of "blue sky low"
//   the big dog   1990             5    -    stop word: dropped before counting
//   big red 99    1990             7    -    not three alphabetic words: dropped
//   bad line                       -    -    no tabs: dropped
//
// Per trigram (r0, r1), total r = r0 + r1:
//   big red ball (2,1) r=3   big red dog (1,3) r=4   big red car (0,1) r=1
//   big red fox (0,2) r=2    blue sky high (1,1) r=2 blue sky low (2,4) r=6
//
// N0 = 2+1+1+2 = 6, N1 = 1+3+1+2+1+4 = 12, so N = 18 (dropped lines are not counted).
//
// Job 2: each trigram (r0,r1) adds key r0 -> (1,0,r1,0), key r1 -> (0,1,0,r0) and a zero
// marker at key r0+r1 (zero keys skipped). Rows N0,N1,T01,T10:
//   ball (2,1): k2 (1,0,1,0); k1 (0,1,0,2); k3 marker
//   dog  (1,3): k1 (1,0,3,0); k3 (0,1,0,1); k4 marker
//   car  (0,1): k1 (0,1,0,0); k1 marker
//   fox  (0,2): k2 (0,1,0,0); k2 marker
//   high (1,1): k1 (1,0,1,0); k1 (0,1,0,1); k2 marker
//   low  (2,4): k2 (1,0,4,0); k4 (0,1,0,2); k6 marker
//   r=1: 2,3,4,3   r=2: 2,1,5,0   r=3: 0,1,0,1   r=4: 0,1,0,2   r=6: 0,0,0,0
//
// P_del = (T01 + T10) / (N * (N0 + N1)) with the row for each trigram's own total r:
//   big red dog   r=4: 2 / (18*1) = 1/9
//   big red fox   r=2: 5 / (18*3) = 5/54
//   big red car   r=1: 7 / (18*5) = 7/90
//   big red ball  r=3: 1 / (18*1) = 1/18
//   blue sky high r=2: 5 / (18*3) = 5/54
//   blue sky low  r=6: row is 0,0,0,0 (N0+N1 = 0): skipped, no output line
class PipelineEndToEndTest {

    private static final String CORPUS = String.join("\n",
            "big red ball\t1990\t2\t1\t1",
            "big red ball\t1991\t1\t1\t1",
            "big red ball\t1992\t0\t1\t1",
            "big red dog\t1990\t3\t1\t1",
            "big red dog\t2000\t1\t1\t1",
            "big red car\t1992\t1\t1\t1",
            "big red fox\t2000\t2\t1\t1",
            "blue sky high\t1990\t1\t1\t1",
            "blue sky high\t2000\t1\t1\t1",
            "blue sky low\t1990\t4\t1\t1",
            "blue sky low\t1991\t2\t1\t1",
            "the big dog\t1990\t5\t1\t1",
            "big red 99\t1990\t7\t1\t1",
            "bad line") + "\n";

    // Job 1 counts per trigram, as "r0,r1" (the same for pairs and stripes).
    private static final Map<String, String> EXPECTED_JOB1_COUNTS = new TreeMap<>();
    static {
        EXPECTED_JOB1_COUNTS.put("big red ball", "2,1");
        EXPECTED_JOB1_COUNTS.put("big red car", "0,1");
        EXPECTED_JOB1_COUNTS.put("big red dog", "1,3");
        EXPECTED_JOB1_COUNTS.put("big red fox", "0,2");
        EXPECTED_JOB1_COUNTS.put("blue sky high", "1,1");
        EXPECTED_JOB1_COUNTS.put("blue sky low", "2,4");
    }

    // Job 2 parameter rows, "r<TAB>N0,N1,T01,T10" (identical for pairs and stripes).
    private static final List<String> EXPECTED_JOB2_PARAMS = Arrays.asList(
            "1\t2,3,4,3",
            "2\t2,1,5,0",
            "3\t0,1,0,1",
            "4\t0,1,0,2",
            "6\t0,0,0,0");

    // Expected P_del per trigram (joint; this is what job3_probs holds). The LinkedHashMap
    // order is the required final order: w1 w2 ASC, then probability DESC. "blue sky low"
    // (r=6, 0/0 row) is absent: skipped.
    private static final Map<String, Double> EXPECTED_P_DEL = new LinkedHashMap<>();
    static {
        EXPECTED_P_DEL.put("big red dog", 1.0 / 9);
        EXPECTED_P_DEL.put("big red fox", 5.0 / 54);
        EXPECTED_P_DEL.put("big red car", 7.0 / 90);
        EXPECTED_P_DEL.put("big red ball", 1.0 / 18);
        EXPECTED_P_DEL.put("blue sky high", 5.0 / 54);
    }

    // Prefix sums of the joint values above: "big red" = 1/9+5/54+7/90+1/18 = 91/270,
    // "blue sky" = 5/54. final/ holds the conditional P(w3 | w1 w2), same key order
    // (normalization preserves the within-prefix ordering).
    private static final double BIG_RED_SUM = 1.0 / 9 + 5.0 / 54 + 7.0 / 90 + 1.0 / 18;

    private static final Map<String, Double> EXPECTED_CONDITIONAL = new LinkedHashMap<>();
    static {
        EXPECTED_CONDITIONAL.put("big red dog", (1.0 / 9) / BIG_RED_SUM);
        EXPECTED_CONDITIONAL.put("big red fox", (5.0 / 54) / BIG_RED_SUM);
        EXPECTED_CONDITIONAL.put("big red car", (7.0 / 90) / BIG_RED_SUM);
        EXPECTED_CONDITIONAL.put("big red ball", (1.0 / 18) / BIG_RED_SUM);
        EXPECTED_CONDITIONAL.put("blue sky high", 1.0);
    }

    private static final String SKIPPED_TRIGRAM = "blue sky low";

    private static final double TOLERANCE = 1e-12;

    @TempDir
    java.nio.file.Path tmp;

    private java.nio.file.Path corpus;
    private java.nio.file.Path stopWords;

    @BeforeEach
    void writeFixture() throws IOException {
        corpus = tmp.resolve("corpus.tsv");
        stopWords = tmp.resolve("stopwords.txt");
        Files.write(corpus, CORPUS.getBytes(StandardCharsets.UTF_8));
        Files.write(stopWords, "the\n".getBytes(StandardCharsets.UTF_8));
    }

    @ParameterizedTest
    @CsvSource({"pairs,true", "pairs,false", "stripes,true", "stripes,false"})
    void finalOutputHoldsHandComputedProbabilitiesInRequiredOrder(String impl, boolean combiner)
            throws Exception {
        java.nio.file.Path output = runPipeline(impl, combiner);

        List<String> lines = Files.readAllLines(output.resolve("final/part-r-00000"), StandardCharsets.UTF_8);
        List<String> keys = new ArrayList<>();
        for (String line : lines) {
            keys.add(line.split("\t")[0]);
        }
        assertEquals(new ArrayList<>(EXPECTED_CONDITIONAL.keySet()), keys);
        assertProbabilities(lines, EXPECTED_CONDITIONAL);
        assertFalse(keys.contains(SKIPPED_TRIGRAM), "0/0 trigram must be skipped");
    }

    // The defining invariant of the conditional output: for every prefix, the emitted
    // probabilities of all its w3 candidates sum to 1 (within floating-point tolerance).
    @ParameterizedTest
    @ValueSource(strings = {"pairs", "stripes"})
    void finalOutputProbabilitiesSumToOnePerPrefix(String impl) throws Exception {
        java.nio.file.Path output = runPipeline(impl, true);

        List<String> lines = Files.readAllLines(output.resolve("final/part-r-00000"), StandardCharsets.UTF_8);
        Map<String, Double> sums = new TreeMap<>();
        for (String line : lines) {
            String[] fields = line.split("\t");
            String[] words = fields[0].split(" ");
            String prefix = words[0] + " " + words[1];
            sums.merge(prefix, Double.parseDouble(fields[1]), Double::sum);
        }
        assertEquals(new TreeSet<>(Arrays.asList("big red", "blue sky")), sums.keySet());
        for (Map.Entry<String, Double> e : sums.entrySet()) {
            assertEquals(1.0, e.getValue(), 1e-9, "prefix " + e.getKey());
        }
    }

    // Pairs and stripes must agree on the same input: identical final/ contents.
    @ParameterizedTest
    @ValueSource(strings = {"true", "false"})
    void pairsAndStripesFinalOutputsAgree(boolean combiner) throws Exception {
        java.nio.file.Path pairsOut = runPipeline("pairs", combiner);
        java.nio.file.Path stripesOut = runPipeline("stripes", combiner);

        assertEquals(
            Files.readAllLines(pairsOut.resolve("final/part-r-00000"), StandardCharsets.UTF_8),
            Files.readAllLines(stripesOut.resolve("final/part-r-00000"), StandardCharsets.UTF_8));
    }

    @ParameterizedTest
    @ValueSource(strings = {"pairs", "stripes"})
    void job3OutputHoldsHandComputedProbabilities(String impl) throws Exception {
        java.nio.file.Path output = runPipeline(impl, true);

        List<String> lines = Files.readAllLines(output.resolve("job3_probs/part-m-00000"), StandardCharsets.UTF_8);
        assertProbabilities(lines, EXPECTED_P_DEL);
        for (String line : lines) {
            assertFalse(line.startsWith(SKIPPED_TRIGRAM + "\t"), "0/0 trigram must be skipped: " + line);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"pairs", "stripes"})
    void job1AndJob2OutputsHoldHandComputedCounts(String impl) throws Exception {
        java.nio.file.Path output = runPipeline(impl, true);

        NgramTestSupport.Style style = "pairs".equals(impl)
                ? NgramTestSupport.Style.PAIRS
                : NgramTestSupport.Style.STRIPES;
        assertEquals(EXPECTED_JOB1_COUNTS, NgramTestSupport.trigramCounts(style, output.resolve("job1_counts")));
        assertEquals(EXPECTED_JOB2_PARAMS,
                Files.readAllLines(output.resolve("job2_params/part-r-00000"), StandardCharsets.UTF_8));
    }

    // Runs the whole pipeline in-process and returns the output root.
    private java.nio.file.Path runPipeline(String impl, boolean combiner) throws Exception {
        java.nio.file.Path output = tmp.resolve("out-" + impl + "-" + combiner);
        Configuration conf = new Configuration(false);
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        conf.set("input.format", "text");
        conf.setBoolean("use.combiner", combiner);
        conf.set(Job4_SecondarySort.IMPL_KEY, impl);
        Pipeline pipeline = new Pipeline();
        pipeline.setConf(conf);
        assertEquals(0, pipeline.run(new String[] {
                corpus.toString(), output.toString(), stopWords.toString()}));
        return output;
    }

    // Lines are "w1 w2 w3<TAB>probability"; checks the set of trigrams and each value.
    private static void assertProbabilities(List<String> lines, Map<String, Double> expected) {
        assertEquals(expected.size(), lines.size(), "number of output lines");
        for (String line : lines) {
            String[] fields = line.split("\t");
            assertEquals(2, fields.length, line);
            Double want = expected.get(fields[0]);
            assertNotNull(want, "unexpected trigram in output: " + line);
            assertEquals(want, Double.parseDouble(fields[1]), TOLERANCE, line);
        }
    }
}
