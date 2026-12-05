package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;

class FreqTagKeyTest {

    // ---------- FreqTagKey ----------

    // write() then readFields() must give back the same r and tag
    @Test
    void writeThenReadKeepsBothFields() throws Exception {
        FreqTagKey original = new FreqTagKey(123456789012L, FreqTagKey.TAG_TRIGRAM);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        original.write(new DataOutputStream(bytes));

        FreqTagKey copy = new FreqTagKey();
        copy.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));

        assertEquals(123456789012L, copy.getR());
        assertEquals(FreqTagKey.TAG_TRIGRAM, copy.getTag());
    }

    // Sorted by r ascending; within the same r, the parameters (tag 0) come first
    @Test
    void sortsByRThenParamsBeforeTrigrams() {
        List<FreqTagKey> keys = new ArrayList<>(Arrays.asList(
            new FreqTagKey(2, FreqTagKey.TAG_TRIGRAM),
            new FreqTagKey(1, FreqTagKey.TAG_TRIGRAM),
            new FreqTagKey(2, FreqTagKey.TAG_PARAMS),
            new FreqTagKey(1, FreqTagKey.TAG_PARAMS)
        ));
        Collections.sort(keys);

        List<String> order = new ArrayList<>();
        for (FreqTagKey k : keys) {
            order.add(k.toString());
        }
        assertEquals(Arrays.asList("1:0", "1:1", "2:0", "2:1"), order);
    }

    // ---------- FreqPartitioner ----------

    // Parameters and trigrams with the same r must reach the same reducer
    @Test
    void sameRGoesToSameReducerRegardlessOfTag() {
        FreqPartitioner p = new FreqPartitioner();
        Text v = new Text();
        for (long r = 0; r < 1000; r++) {
            assertEquals(
                p.getPartition(new FreqTagKey(r, FreqTagKey.TAG_PARAMS), v, 7),
                p.getPartition(new FreqTagKey(r, FreqTagKey.TAG_TRIGRAM), v, 7),
                "r=" + r
            );
        }
    }

    // Result is always a valid reducer index, including huge r values
    @Test
    void partitionIsAlwaysInRange() {
        FreqPartitioner p = new FreqPartitioner();
        Text v = new Text();
        long[] rs = {0, 1, 42, Integer.MAX_VALUE, Long.MAX_VALUE, -1L};
        for (long r : rs) {
            int part = p.getPartition(new FreqTagKey(r, FreqTagKey.TAG_TRIGRAM), v, 5);
            assertTrue(part >= 0 && part < 5, "r=" + r + " -> " + part);
        }
    }
}
