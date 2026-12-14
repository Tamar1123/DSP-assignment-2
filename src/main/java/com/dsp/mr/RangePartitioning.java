package com.dsp.mr;

/**
 * Monotone (total-order) partitioning on the first word w1 of a bigram prefix.
 * The range starts follow String.compareTo order: uppercase A..Z, lowercase a..z,
 * then every remaining Unicode letter at or above U+0080. Thus counting boundaries
 * <= w1 is monotone for the full mapper-produced word-initial alphabet.
 */
final class RangePartitioning {

    private static final char OTHER_START = '\u0080';
    private static final char[] RANGE_STARTS =
            ("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz" + OTHER_START).toCharArray();

    // Smoothed, capped approximations of English word-initial frequency (lowercase):
    // add a small floor and cap the common-letter contribution so character ranges remain
    // useful at ordinary reducer counts. Uppercase uses the same per-letter profile at 10%
    // of lowercase mass; all non-ASCII letters share a small residual weight of 2.
    private static final double[] LOWERCASE_WEIGHTS = {
        7.0, 3.6, 4.8, 6.3, 3.3, 4.2, 4.0, 7.0, 7.0, 2.15, 2.8, 6.0, 6.4,
        4.3, 4.7, 6.3, 2.03, 4.8, 7.0, 7.0, 3.5, 3.0, 7.0, 2.03, 3.6, 2.05
    };
    private static final double[] CUMULATIVE_WEIGHTS = cumulativeWeights();
    private static final double TOTAL_WEIGHT = CUMULATIVE_WEIGHTS[CUMULATIVE_WEIGHTS.length - 1];

    private RangePartitioning() {}

    /** Returns n-1 sorted boundaries (empty when n <= 1). */
    static String[] boundaries(int numPartitions) {
        int n = Math.max(1, numPartitions);
        String[] bounds = new String[n - 1];
        for (int i = 1; i < n; i++) {
            double target = TOTAL_WEIGHT * i / n;
            int rangeIndex = 0;
            while (rangeIndex < CUMULATIVE_WEIGHTS.length - 1
                    && CUMULATIVE_WEIGHTS[rangeIndex] < target) {
                rangeIndex++;
            }
            // A boundary starts the next character range; several quantiles may land
            // within one weighted range, so repeated boundaries (and empty partitions) are OK.
            int boundaryIndex = Math.min(rangeIndex + 1, RANGE_STARTS.length - 1);
            bounds[i - 1] = String.valueOf(RANGE_STARTS[boundaryIndex]);
        }
        return bounds;
    }

    private static double[] cumulativeWeights() {
        double[] cumulative = new double[RANGE_STARTS.length];
        double total = 0.0;
        for (int i = 0; i < 26; i++) {
            total += LOWERCASE_WEIGHTS[i] * 0.1;
            cumulative[i] = total;
        }
        for (int i = 0; i < 26; i++) {
            total += LOWERCASE_WEIGHTS[i];
            cumulative[26 + i] = total;
        }
        total += 2.0;
        cumulative[52] = total;
        return cumulative;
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
