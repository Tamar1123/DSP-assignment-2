package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;

import org.junit.jupiter.api.Test;

class FreqStatsWritableTest {

    @Test
    void roundTripsThroughSerialization() throws Exception {
        FreqStatsWritable original = new FreqStatsWritable(1, 2, 3, 4);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        original.write(new DataOutputStream(bytes));
        FreqStatsWritable copy = new FreqStatsWritable();
        copy.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        assertEquals(original, copy);
        assertEquals(32, bytes.size());
    }

    @Test
    void addSumsEachFieldAndToStringIsJob3Format() {
        FreqStatsWritable a = new FreqStatsWritable(1, 0, 5, 0);
        a.add(new FreqStatsWritable(0, 1, 0, 7));
        a.add(new FreqStatsWritable(1, 0, 2, 0));
        assertEquals(2, a.getN0());
        assertEquals(1, a.getN1());
        assertEquals(7, a.getT01());
        assertEquals(7, a.getT10());
        assertEquals("2,1,7,7", a.toString());
    }
}
