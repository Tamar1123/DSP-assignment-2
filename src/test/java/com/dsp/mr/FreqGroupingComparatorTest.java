package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class FreqGroupingComparatorTest {

    private final FreqGroupingComparator grouping = new FreqGroupingComparator();

    // Same r, different tag -> same group (one reduce call for params + trigrams)
    @Test
    void sameRDifferentTagIsSameGroup() {
        FreqTagKey params = new FreqTagKey(1, FreqTagKey.TAG_PARAMS);
        FreqTagKey trigram = new FreqTagKey(1, FreqTagKey.TAG_TRIGRAM);
        assertEquals(0, grouping.compare(params, trigram));
        assertEquals(0, grouping.compare(trigram, params));
    }

    // Different r -> different groups, in ascending order of r
    @Test
    void differentRIsDifferentGroup() {
        FreqTagKey one = new FreqTagKey(1, FreqTagKey.TAG_TRIGRAM);
        FreqTagKey two = new FreqTagKey(2, FreqTagKey.TAG_PARAMS);
        assertTrue(grouping.compare(one, two) < 0);
        assertTrue(grouping.compare(two, one) > 0);
    }
}
