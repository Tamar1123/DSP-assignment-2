package com.dsp.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.WritableComparable;

public class TrigramProbKey implements WritableComparable<TrigramProbKey> {
    private String w1, w2, w3;
    private double probability;

    public TrigramProbKey() {}

    public TrigramProbKey(String w1, String w2, String w3, double probability) {
        this.w1 = w1;
        this.w2 = w2;
        this.w3 = w3;
        this.probability = probability;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeUTF(w1);
        out.writeUTF(w2);
        out.writeUTF(w3);
        out.writeDouble(probability);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        this.w1 = in.readUTF();
        this.w2 = in.readUTF();
        this.w3 = in.readUTF();
        this.probability = in.readDouble();
    }

    @Override
    public int compareTo(TrigramProbKey other) {
        int cmp = compareCodepoints(this.w1, other.w1);
        if (cmp != 0) return cmp;

        cmp = compareCodepoints(this.w2, other.w2);
        if (cmp != 0) return cmp;

        cmp = Double.compare(other.probability, this.probability);
        if (cmp != 0) return cmp;

        return compareCodepoints(this.w3, other.w3);
    }

    /**
     * Compares by Unicode code point, i.e. UTF-8 (Hadoop {@link org.apache.hadoop.io.Text})
     * order and Python string order. {@link String#compareTo} compares UTF-16 code units,
     * which orders supplementary characters (surrogate pairs) below U+E000..U+FFFF; the two
     * orders agree for BMP-only strings, so this only matters for astral characters.
     */
    static int compareCodepoints(String a, String b) {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length()) {
            int ca = a.codePointAt(i);
            int cb = b.codePointAt(j);
            if (ca != cb) {
                return Integer.compare(ca, cb);
            }
            i += Character.charCount(ca);
            j += Character.charCount(cb);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }

    public String getW1() {
        return w1;
    }

    public String getW2() {
        return w2;
    }

    public String getW3() {
        return w3;
    }

    public double getProbability() {
        return probability;
    }

}
