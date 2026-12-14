package com.dsp.mr;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

public class PrefixGroupingComparator extends WritableComparator {
    public PrefixGroupingComparator() {
        super(TrigramProbKey.class, true);
    }

    @Override
    public int compare(WritableComparable a, WritableComparable b) {
        TrigramProbKey k1 = (TrigramProbKey) a;
        TrigramProbKey k2 = (TrigramProbKey) b;
        int cmp = TrigramProbKey.compareCodepoints(k1.getW1(), k2.getW1());
        if (cmp != 0) return cmp;
        return TrigramProbKey.compareCodepoints(k1.getW2(), k2.getW2());
    }

}
