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
        int cmp = this.w1.compareTo(other.w1);
        if (cmp != 0) return cmp;

        cmp = this.w2.compareTo(other.w2);
        if (cmp != 0) return cmp;

        cmp = Double.compare(other.probability, this.probability);
        if (cmp != 0) return cmp;

        return this.w3.compareTo(other.w3);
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
