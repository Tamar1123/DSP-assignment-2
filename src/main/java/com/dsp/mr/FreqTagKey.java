package com.dsp.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.WritableComparable;

public class FreqTagKey implements WritableComparable<FreqTagKey> {
    public static final int TAG_PARAMS = 0;
    public static final int TAG_TRIGRAM = 1;

    private long r;
    private int tag;

    public FreqTagKey() {}

    public FreqTagKey(long r, int tag) {
        this.tag = tag;
        this.r = r;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(r);
        out.writeInt(tag);
    }
    @Override
    public void readFields(DataInput in) throws IOException {
        r = in.readLong();
        tag = in.readInt();
    }
    @Override
    public int compareTo(FreqTagKey other) {
        int cmp = Long.compare(this.r, other.r);
        if (cmp != 0) {
            return cmp;
        }  
        return Integer.compare(this.tag, other.tag);     
    }

    public long getR() {
        return this.r;
    }

    public int getTag() {
        return this.tag;
    }

    @Override
    public String toString() {
        return r + ":" + tag;
    }
}
