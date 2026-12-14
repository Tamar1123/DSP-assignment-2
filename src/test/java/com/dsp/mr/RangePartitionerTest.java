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
        "a", "ab", "apple", "banana", "big", "cat", "dog", "zebra", "zz", "Apple", "1st", "~x"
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
