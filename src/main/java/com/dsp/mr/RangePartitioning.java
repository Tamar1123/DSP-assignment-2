package com.dsp.mr;

/**
 * Monotone (total-order) partitioning on the first word w1 of a bigram prefix.
 *
 * Partition index = number of split boundaries that are <= w1, so the index is
 * non-decreasing in String order. Concatenating reducer outputs in partition
 * order therefore yields globally sorted "w1 w2" output. Boundaries are spread
 * evenly over 'a'..'z' so typical lowercase words are balanced; any reducer
 * count >= 1 is accepted (boundaries may repeat when n > 26, which only leaves
 * some partitions empty).
 */
final class RangePartitioning {

    private RangePartitioning() {}

    /** Returns n-1 sorted boundaries (empty when n <= 1). */
    static String[] boundaries(int numPartitions) {
        int n = Math.max(1, numPartitions);
        String[] bounds = new String[n - 1];
        for (int i = 1; i < n; i++) {
            int letter = (i * 26) / n;          // 0..25, non-decreasing in i
            bounds[i - 1] = String.valueOf((char) ('a' + letter));
        }
        return bounds;
    }

    /** Index in [0, bounds.length] of the first boundary greater than w1 (binary search). */
    static int partitionOf(String w1, String[] bounds) {
        int lo = 0;
        int hi = bounds.length;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (bounds[mid].compareTo(w1) <= 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }
}
