package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;

class RangePartitionerTest {

    private static final String[] WORDS = {
        "a", "ab", "apple", "banana", "big", "cat", "dog", "zebra", "zz", "Apple", "Zebra",
        "éclair", "Жук", "1st", "~x"
    };

    private static List<String> sampleWords() {
        List<String> words = new java.util.ArrayList<>(Arrays.asList(WORDS));
        Random rnd = new Random(42);
        for (int i = 0; i < 300; i++) {
            StringBuilder sb = new StringBuilder();
            int len = 1 + rnd.nextInt(6);
            for (int j = 0; j < len; j++) {
                sb.append((char) ('a' + rnd.nextInt(26)));
            }
            words.add(sb.toString());
        }
        words.sort(null);
        return words;
    }

    // Monotone: w1 <= w1' implies partition(w1) <= partition(w1'), for any reducer count incl. 1.
    @Test
    void partitionIsMonotoneInW1() {
        List<String> words = sampleWords();
        for (int n : new int[] {1, 2, 3, 5, 10, 26, 40}) {
            String[] bounds = RangePartitioning.boundaries(n);
            int prev = -1;
            for (String w : words) {
                int p = RangePartitioning.partitionOf(w, bounds);
                assertTrue(p >= 0 && p < n, "out of range for n=" + n + " w=" + w);
                assertTrue(p >= prev, "not monotone for n=" + n + " at w=" + w);
                prev = p;
            }
        }
    }

    @Test
    void boundariesAreSortedSingleCharactersAndHaveNMinusOneEntries() {
        for (int n : new int[] {1, 2, 16, 40}) {
            String[] bounds = RangePartitioning.boundaries(n);
            assertEquals(Math.max(0, n - 1), bounds.length);
            for (int i = 0; i < bounds.length; i++) {
                assertEquals(1, bounds[i].length(), "boundary must be one UTF-16 code unit");
                if (i > 0) {
                    assertTrue(bounds[i - 1].compareTo(bounds[i]) <= 0,
                            "boundaries must be non-decreasing");
                }
            }
        }
    }

    @Test
    void singlePartitionHasNoBoundariesAndGetsEveryWord() {
        String[] bounds = RangePartitioning.boundaries(1);
        assertEquals(0, bounds.length);
        for (String word : new String[] {"Zebra", "apple", "éclair", "Жук"}) {
            assertEquals(0, RangePartitioning.partitionOf(word, bounds));
        }
    }

    @Test
    void sixteenPartitionsAreRoughlyBalancedByTheWeightModel() {
        // Validates the weight model only: the shares below are recomputed from the same
        // weights RangePartitioning uses, so this says the quantile placement is sane, not
        // that real corpus data is balanced. Smoothed/capped English estimates; uppercase
        // is 10% of lowercase frequency, non-ASCII letters have a small residual share.
        double[] lowercase = {
            7.0, 3.6, 4.8, 6.3, 3.3, 4.2, 4.0, 7.0, 7.0, 2.15, 2.8, 6.0, 6.4,
            4.3, 4.7, 6.3, 2.03, 4.8, 7.0, 7.0, 3.5, 3.0, 7.0, 2.03, 3.6, 2.05
        };
        String[] bounds = RangePartitioning.boundaries(16);
        double[] shares = new double[16];
        for (int i = 0; i < lowercase.length; i++) {
            char lower = (char) ('a' + i);
            char upper = (char) ('A' + i);
            shares[RangePartitioning.partitionOf(String.valueOf(upper), bounds)] += lowercase[i] * 0.1;
            shares[RangePartitioning.partitionOf(String.valueOf(lower), bounds)] += lowercase[i];
        }
        shares[RangePartitioning.partitionOf("\u0080", bounds)] += 2.0;

        double smallest = Double.POSITIVE_INFINITY;
        double largest = 0.0;
        for (double share : shares) {
            assertTrue(share > 0.0, "all 16 partitions should have a nonzero modeled share");
            smallest = Math.min(smallest, share);
            largest = Math.max(largest, share);
        }
        assertTrue(largest <= 2.0 * smallest,
                "largest modeled share should be at most about 2x the smallest: "
                        + Arrays.toString(shares));
    }

    @Test
    void singleReducerGetsEverything() {
        TrigramProbKey k = new TrigramProbKey("zebra", "x", "y", 0.1);
        assertEquals(0, new PrefixPartitioner().getPartition(k, new Text("v"), 1));
        assertEquals(0, new StripesRangePartitioner().getPartition(new Text("zebra x"), new Text("v"), 1));
    }

    // Same w1 always lands in the same partition (so one reducer sees the whole prefix group).
    @Test
    void sameW1SamePartition() {
        PrefixPartitioner p = new PrefixPartitioner();
        int a = p.getPartition(new TrigramProbKey("big", "red", "dog", 0.3), new Text("x"), 7);
        int b = p.getPartition(new TrigramProbKey("big", "blue", "cat", 0.9), new Text("y"), 7);
        assertEquals(a, b);
    }

    // Concatenating partitions in index order yields "w1 w2" in sorted order.
    @Test
    void stripesConcatenationIsGloballySorted() {
        List<String> words = sampleWords();
        int n = 6;
        StripesRangePartitioner p = new StripesRangePartitioner();
        List<String> keys = new java.util.ArrayList<>();
        for (int i = 0; i + 1 < words.size(); i += 2) {
            keys.add(words.get(i) + " " + words.get(i + 1));
        }
        keys.sort(null);
        int prev = -1;
        for (String k : keys) {
            int part = p.getPartition(new Text(k), new Text("v"), n);
            assertTrue(part >= prev, "not sorted by partition at " + k);
            prev = part;
        }
    }
}
