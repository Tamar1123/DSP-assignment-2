package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

import org.junit.jupiter.api.Test;

class StripeWritableTest {

    @Test
    void roundTripAndMerge() throws IOException {
        StripeWritable a = new StripeWritable();
        a.add("cherry", 10, 4);
        a.add("dog", 6, 0);
        StripeWritable b = new StripeWritable();
        b.add("dog", 0, 3);

        StripeWritable merged = new StripeWritable();
        merged.merge(a);
        merged.merge(b);
        assertEquals("cherry:10:4,dog:6:3", merged.toString());

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        merged.write(new DataOutputStream(bytes));
        StripeWritable copy = new StripeWritable();
        copy.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        assertEquals(merged.toString(), copy.toString());
    }
}
