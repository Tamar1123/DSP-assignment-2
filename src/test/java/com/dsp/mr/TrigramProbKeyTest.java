package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;

/**
 * Ordering parity: pairs (TrigramProbKey) must sort words exactly like stripes (Text, which
 * compares UTF-8 bytes) and Python (code points). String.compareTo compares UTF-16 code
 * units, so a supplementary character (surrogate pair) would sort below U+E000..U+FFFF.
 */
class TrigramProbKeyTest {

    // U+10400 (DESERET CAPITAL LONG I) and U+F900 (CJK COMPATIBILITY IDEOGRAPH).
    private static final String ASTRAL = "\uD801\uDC00";
    private static final String HIGH_BMP = "\uF900";

    private static int sign(int value) {
        return Integer.compare(value, 0);
    }

    @Test
    void utf16OrderDiffersFromCodepointOrder() {
        // The surrogate pair 0xD801 is below 0xF900 in UTF-16, so String.compareTo says
        // U+10400 < U+F900; UTF-8/Text (and code points) say the opposite.
        assertTrue(HIGH_BMP.compareTo(ASTRAL) > 0);
        assertTrue(new Text(HIGH_BMP).compareTo(new Text(ASTRAL)) < 0);
        assertTrue(TrigramProbKey.compareCodepoints(HIGH_BMP, ASTRAL) < 0);
        assertTrue(TrigramProbKey.compareCodepoints(ASTRAL, HIGH_BMP) > 0);
    }

    @Test
    void w1OrderMatchesTextOrder() {
        TrigramProbKey astral = new TrigramProbKey(ASTRAL, "a", "b", 1.0);
        TrigramProbKey highBmp = new TrigramProbKey(HIGH_BMP, "a", "b", 1.0);
        assertEquals(sign(new Text(ASTRAL).compareTo(new Text(HIGH_BMP))),
                sign(astral.compareTo(highBmp)));
        assertEquals(sign(new Text(HIGH_BMP).compareTo(new Text(ASTRAL))),
                sign(highBmp.compareTo(astral)));
    }

    @Test
    void w2OrderMatchesTextOrder() {
        TrigramProbKey astral = new TrigramProbKey("a", ASTRAL, "b", 1.0);
        TrigramProbKey highBmp = new TrigramProbKey("a", HIGH_BMP, "b", 1.0);
        assertEquals(sign(new Text(ASTRAL).compareTo(new Text(HIGH_BMP))),
                sign(astral.compareTo(highBmp)));
    }

    @Test
    void w3TieBreakMatchesTextOrder() {
        // Equal prefixes and equal probabilities, so w3 decides.
        TrigramProbKey astral = new TrigramProbKey("a", "b", ASTRAL, 0.5);
        TrigramProbKey highBmp = new TrigramProbKey("a", "b", HIGH_BMP, 0.5);
        assertEquals(sign(new Text(ASTRAL).compareTo(new Text(HIGH_BMP))),
                sign(astral.compareTo(highBmp)));
        assertEquals(sign(new Text(HIGH_BMP).compareTo(new Text(ASTRAL))),
                sign(highBmp.compareTo(astral)));
    }

    @Test
    void groupingUsesTheSameOrderAsSorting() {
        PrefixGroupingComparator grouping = new PrefixGroupingComparator();
        TrigramProbKey astral = new TrigramProbKey(ASTRAL, "a", "b", 1.0);
        TrigramProbKey highBmp = new TrigramProbKey(HIGH_BMP, "a", "b", 1.0);
        assertEquals(sign(astral.compareTo(highBmp)), sign(grouping.compare(astral, highBmp)));

        // Same w1, w2 differs.
        TrigramProbKey astralW2 = new TrigramProbKey("z", ASTRAL, "b", 1.0);
        TrigramProbKey highBmpW2 = new TrigramProbKey("z", HIGH_BMP, "b", 1.0);
        assertEquals(sign(astralW2.compareTo(highBmpW2)),
                sign(grouping.compare(astralW2, highBmpW2)));
        // Same prefix -> same group regardless of w3/probability.
        TrigramProbKey samePrefix = new TrigramProbKey("z", HIGH_BMP, "other", 0.1);
        assertEquals(0, grouping.compare(highBmpW2, samePrefix));
    }

    @Test
    void bmpOnlyStringsKeepStringOrder() {
        assertEquals(sign("apple".compareTo("banana")),
                sign(TrigramProbKey.compareCodepoints("apple", "banana")));
        assertEquals(sign("abc".compareTo("abcd")),
                sign(TrigramProbKey.compareCodepoints("abc", "abcd")));
        assertEquals(0, TrigramProbKey.compareCodepoints("abc", "abc"));
    }
}
