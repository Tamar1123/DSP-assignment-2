package com.dsp;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

import org.apache.hadoop.io.Writable;

// The four deleted-estimation statistics accumulated for one Job 2 key k.
// Job2Parser.contributions emits, for a trigram with half counts (r0, r1):
//   key r0    -> n0 += 1, t01 += r1
//   key r1    -> n1 += 1, t10 += r0
//   key r0+r1 -> zero marker, only when r0 > 0 && r1 > 0 (one-sided totals already have a row)
// Hence, at a key k:
//   n0  = N_k^0  : trigram types with r0 == k
//   n1  = N_k^1  : trigram types with r1 == k
//   t01 = T_k^01 : sum of r1 over types with r0 == k
//   t10 = T_k^10 : sum of r0 over types with r1 == k
// Job 3 reads the row at r = r0 + r1 and computes (t01 + t10) / (N * (n0 + n1)).
// All fields are plain sums, so add() is associative and commutative and the
// same reduce logic can run as combiner and reducer.
public class FreqStatsWritable implements Writable {

  private long n0;
  private long n1;
  private long t01;
  private long t10;

  public FreqStatsWritable() {
  }

  public FreqStatsWritable(long n0, long n1, long t01, long t10) {
    set(n0, n1, t01, t10);
  }

  public void set(long n0, long n1, long t01, long t10) {
    this.n0 = n0;
    this.n1 = n1;
    this.t01 = t01;
    this.t10 = t10;
  }

  public void add(FreqStatsWritable other) {
    n0 += other.n0;
    n1 += other.n1;
    t01 += other.t01;
    t10 += other.t10;
  }

  public long getN0() {
    return n0;
  }

  public long getN1() {
    return n1;
  }

  public long getT01() {
    return t01;
  }

  public long getT10() {
    return t10;
  }

  @Override
  public void write(DataOutput out) throws IOException {
    out.writeLong(n0);
    out.writeLong(n1);
    out.writeLong(t01);
    out.writeLong(t10);
  }

  @Override
  public void readFields(DataInput in) throws IOException {
    n0 = in.readLong();
    n1 = in.readLong();
    t01 = in.readLong();
    t10 = in.readLong();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof FreqStatsWritable)) {
      return false;
    }
    FreqStatsWritable f = (FreqStatsWritable) o;
    return n0 == f.n0 && n1 == f.n1 && t01 == f.t01 && t10 == f.t10;
  }

  @Override
  public int hashCode() {
    return Objects.hash(n0, n1, t01, t10);
  }

  // "N0,N1,T01,T10" - the value half of a Job 3 parameter row.
  @Override
  public String toString() {
    return n0 + "," + n1 + "," + t01 + "," + t10;
  }
}
