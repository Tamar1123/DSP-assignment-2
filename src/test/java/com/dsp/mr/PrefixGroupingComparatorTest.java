package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class PrefixGroupingComparatorTest {

    private final PrefixGroupingComparator grouping = new PrefixGroupingComparator();

    // Same prefix, different w3/probability -> same group (one reduce call per prefix)
    @Test
    void samePrefixDifferentW3IsSameGroup() {
        TrigramProbKey a = new TrigramProbKey("big", "red", "dog", 0.3);
        TrigramProbKey b = new TrigramProbKey("big", "red", "cat", 0.9);
        assertEquals(0, grouping.compare(a, b));
        assertEquals(0, grouping.compare(b, a));
    }

    // Different prefix -> different groups, in ascending order of (w1, w2)
    @Test
    void differentPrefixIsDifferentGroup() {
        TrigramProbKey apple = new TrigramProbKey("apple", "banana", "cat", 0.5);
        TrigramProbKey big = new TrigramProbKey("big", "red", "dog", 0.9);
        assertTrue(grouping.compare(apple, big) < 0);
        assertTrue(grouping.compare(big, apple) > 0);

        TrigramProbKey w2 = new TrigramProbKey("big", "blue", "dog", 0.9);
        assertTrue(grouping.compare(w2, big) < 0);
        assertTrue(grouping.compare(big, w2) > 0);
    }
}
