package com.dsp;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.io.Writable;

// Stripe for the stripes style: maps each w3 to its counts (r0, r1).
// Entries are kept sorted by w3, so output and serialization are deterministic.
// The stripe owns its arrays: add()/merge() copy values, so a reused
// input object is never retained by reference.
public class StripeWritable implements Writable {

  private final Map<String, long[]> entries = new TreeMap<>();

  public StripeWritable() {
  }

  public void add(String w3, long r0, long r1) {
    long[] counts = entries.computeIfAbsent(w3, k -> new long[2]);
    counts[0] += r0;
    counts[1] += r1;
  }

  public void merge(StripeWritable other) {
    for (Map.Entry<String, long[]> e : other.entries.entrySet()) {
      add(e.getKey(), e.getValue()[0], e.getValue()[1]);
    }
  }

  public Map<String, long[]> getEntries() {
    return Collections.unmodifiableMap(entries);
  }

  @Override
  public void write(DataOutput out) throws IOException {
    out.writeInt(entries.size());
    for (Map.Entry<String, long[]> e : entries.entrySet()) {
      out.writeUTF(e.getKey());
      out.writeLong(e.getValue()[0]);
      out.writeLong(e.getValue()[1]);
    }
  }

  @Override
  public void readFields(DataInput in) throws IOException {
    entries.clear();
    int size = in.readInt();
    for (int i = 0; i < size; i++) {
      String w3 = in.readUTF();
      long r0 = in.readLong();
      long r1 = in.readLong();
      entries.put(w3, new long[] {r0, r1});
    }
  }

  // Text output form: "w3:r0:r1,w3:r0:r1,..."
  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder();
    for (Map.Entry<String, long[]> e : entries.entrySet()) {
      if (sb.length() > 0) {
        sb.append(',');
      }
      sb.append(e.getKey()).append(':').append(e.getValue()[0]).append(':').append(e.getValue()[1]);
    }
    return sb.toString();
  }
}
