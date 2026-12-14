package com.dsp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Map;

import org.junit.jupiter.api.Test;

class StatsStripeWritableTest {

    private static byte[] serialize(StatsStripeWritable stripe) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        stripe.write(out);
        out.flush();
        return bytes.toByteArray();
    }

    private static StatsStripeWritable deserialize(byte[] bytes) throws IOException {
        StatsStripeWritable stripe = new StatsStripeWritable();
        stripe.readFields(new DataInputStream(new ByteArrayInputStream(bytes)));
        return stripe;
    }

    @Test
    void addAccumulatesContributionsPerTotal() {
        StatsStripeWritable stripe = new StatsStripeWritable();
        stripe.add(1, 2); // k1 (1,0,2,0); k2 (0,1,0,1); k3 marker
        stripe.add(2, 0); // k2 (1,0,0,0); no marker (one-sided)
        stripe.add(0, 4); // k4 (0,1,0,0); no marker (one-sided)
        stripe.add(0, 0); // nothing

        Map<Long, FreqStatsWritable> stats = stripe.getStats();
        assertEquals(4, stats.size());
        assertEquals(new FreqStatsWritable(1, 0, 2, 0), stats.get(1L));
        assertEquals(new FreqStatsWritable(1, 1, 0, 1), stats.get(2L));
        assertEquals(new FreqStatsWritable(0, 0, 0, 0), stats.get(3L));
        assertEquals(new FreqStatsWritable(0, 1, 0, 0), stats.get(4L));
    }

    // One-sided trigrams add no zero marker: the stripe holds only the half-keys.
    @Test
    void oneSidedAddHasNoMarkerEntry() {
        StatsStripeWritable stripe = new StatsStripeWritable();
        stripe.add(2, 0);
        assertEquals(1, stripe.getStats().size());
        assertEquals(new FreqStatsWritable(1, 0, 0, 0), stripe.getStats().get(2L));
    }

    @Test
    void addRawAddsToKey() {
        StatsStripeWritable stripe = new StatsStripeWritable();
        stripe.addRaw(7, 1, 2, 3, 4);
        stripe.addRaw(7, 1, 0, 1, 0);
        assertEquals(1, stripe.getStats().size());
        assertEquals(new FreqStatsWritable(2, 2, 4, 4), stripe.getStats().get(7L));
    }

    @Test
    void mergeSumsElementWiseAndCopiesValues() {
        StatsStripeWritable dest = new StatsStripeWritable();
        dest.add(1, 2); // k1 (1,0,2,0); k2 (0,1,0,1); k3 marker

        StatsStripeWritable other = new StatsStripeWritable();
        other.add(2, 0); // k2 (1,0,0,0); no marker (one-sided)
        other.add(0, 1); // k1 (0,1,0,0); no marker (one-sided)

        dest.merge(other);
        assertEquals(new FreqStatsWritable(1, 1, 2, 0), dest.getStats().get(1L));
        assertEquals(new FreqStatsWritable(1, 1, 0, 1), dest.getStats().get(2L));
        assertEquals(new FreqStatsWritable(0, 0, 0, 0), dest.getStats().get(3L));

        // The merged stripe must own its values: mutating the source afterwards
        // (as Hadoop does with reused value objects) must not change dest.
        other.add(100, 100);
        other.addRaw(2, 5, 5, 5, 5);
        assertEquals(new FreqStatsWritable(1, 1, 0, 1), dest.getStats().get(2L));
        assertNotSame(other.getStats().get(2L), dest.getStats().get(2L));
    }

    @Test
    void serializationIsDeterministicRegardlessOfInsertionOrder() throws IOException {
        StatsStripeWritable first = new StatsStripeWritable();
        first.add(5, 1);
        first.add(1, 2);
        first.add(3, 0);

        StatsStripeWritable second = new StatsStripeWritable();
        second.add(3, 0);
        second.add(1, 2);
        second.add(5, 1);

        assertArrayEquals(serialize(first), serialize(second));
    }

    @Test
    void emptyStripeRoundTripsThroughSerialization() throws IOException {
        StatsStripeWritable empty = new StatsStripeWritable();

        StatsStripeWritable copy = deserialize(serialize(empty));
        assertEquals(empty, copy);
        assertEquals(0, copy.getStats().size());
    }

    @Test
    void roundTripPreservesEveryEntry() throws IOException {
        StatsStripeWritable stripe = new StatsStripeWritable();
        stripe.add(5, 1);
        stripe.add(1, 2);
        stripe.add(3, 0);

        StatsStripeWritable copy = deserialize(serialize(stripe));
        assertEquals(stripe, copy);
        assertEquals(stripe.getStats(), copy.getStats());
    }
}
