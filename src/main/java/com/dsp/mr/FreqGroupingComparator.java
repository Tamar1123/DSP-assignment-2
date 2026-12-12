package com.dsp.mr;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

public class FreqGroupingComparator extends WritableComparator {
    public FreqGroupingComparator() {
        super(FreqTagKey.class, true);
    }

    @Override 
    public int compare(WritableComparable a, WritableComparable b) {
        FreqTagKey k1 = (FreqTagKey) a;
        FreqTagKey k2 = (FreqTagKey) b;
        return Long.compare(k1.getR(), k2.getR());
    }
    
}
