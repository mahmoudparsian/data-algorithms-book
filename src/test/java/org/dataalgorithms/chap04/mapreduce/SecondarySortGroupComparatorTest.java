package org.dataalgorithms.chap04.mapreduce;

import org.junit.Test;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import edu.umd.cloud9.io.pair.PairOfStrings;

public class SecondarySortGroupComparatorTest {
    @Test
    public void testCompare() {
        SecondarySortGroupComparator ssgc = new SecondarySortGroupComparator();

        PairOfStrings pos1 = new PairOfStrings("someUser", "1");
        PairOfStrings pos2 = new PairOfStrings("someUser", "2");
        PairOfStrings pos3 = new PairOfStrings("someOtherUser", "1");
        PairOfStrings pos4 = new PairOfStrings("someOtherUser", "2");

        assertEquals(0, ssgc.compare(pos1, pos2));
        assertEquals(0, ssgc.compare(pos3, pos4));
        assertNotEquals(0, ssgc.compare(pos1, pos3));
        assertNotEquals(0, ssgc.compare(pos2, pos4));

        assertTrue(ssgc.compare(pos1, pos3) > 0);
        assertTrue(ssgc.compare(pos3, pos1) < 0);
    }
}
