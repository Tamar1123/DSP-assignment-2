package com.dsp;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

import org.apache.hadoop.io.Writable;

// A stripe for the Job 2 stripes shuffle: statistic key -> its four statistics.
// The map is keyed by the same keys Job2Parser.contributions emits (r0, r1, and r0+r1
// when both are positive) and holds at most one entry per distinct key. Entries are kept sorted by key, so
// serialization is deterministic. The stripe owns
// its values: add()/merge() always accumulate into stripe-owned objects, so a reused
// input object is never retained by reference.
public class StatsStripeWritable implements Writable {

  private final Map<Long, FreqStatsWritable> stats = new TreeMap<>();

  public StatsStripeWritable() {
  }

  // Adds one trigram's contributions (keys r0, r1, and r0+r1 when both are positive).
  public void add(long r0, long r1) {
    Job2Parser.contributions(r0, r1, (key, n0, n1, t01, t10) -> {
      FreqStatsWritable acc = stats.get(key);
      if (acc == null) {
        acc = new FreqStatsWritable();
        stats.put(key, acc);
      }
      acc.set(acc.getN0() + n0, acc.getN1() + n1, acc.getT01() + t01, acc.getT10() + t10);
    });
  }

  // Adds a raw contribution under key.
  public void addRaw(long key, long n0, long n1, long t01, long t10) {
    FreqStatsWritable acc = stats.get(key);
    if (acc == null) {
      acc = new FreqStatsWritable();
      stats.put(key, acc);
    }
    acc.set(acc.getN0() + n0, acc.getN1() + n1, acc.getT01() + t01, acc.getT10() + t10);
  }

  // Element-wise sum of another stripe into this one. Values are copied into
  // stripe-owned objects; the other stripe's values are never retained.
  public void merge(StatsStripeWritable other) {
    Job2Parser.mergeIntoStats(stats, other.stats);
  }

  public void clear() {
    stats.clear();
  }

  public Map<Long, FreqStatsWritable> getStats() {
    return Collections.unmodifiableMap(stats);
  }

  @Override
  public void write(DataOutput out) throws IOException {
    out.writeInt(stats.size());
    for (Map.Entry<Long, FreqStatsWritable> e : stats.entrySet()) {
      out.writeLong(e.getKey());
      e.getValue().write(out);
    }
  }

  @Override
  public void readFields(DataInput in) throws IOException {
    stats.clear();
    int size = in.readInt();
    for (int i = 0; i < size; i++) {
      long t = in.readLong();
      FreqStatsWritable value = new FreqStatsWritable();
      value.readFields(in);
      stats.put(t, value);
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof StatsStripeWritable)) {
      return false;
    }
    StatsStripeWritable other = (StatsStripeWritable) o;
    return stats.equals(other.stats);
  }

  @Override
  public int hashCode() {
    return Objects.hash(stats);
  }

  // Deterministic text form, mainly for diagnostics: "t=N0,N1,T01,T10;...".
  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder();
    for (Map.Entry<Long, FreqStatsWritable> e : stats.entrySet()) {
      if (sb.length() > 0) {
        sb.append(';');
      }
      sb.append(e.getKey()).append('=').append(e.getValue());
    }
    return sb.toString();
  }
}
