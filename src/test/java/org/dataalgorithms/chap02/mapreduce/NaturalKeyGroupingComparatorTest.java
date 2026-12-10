package org.dataalgorithms.chap02.mapreduce;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import org.junit.Test;
import org.mockito.Mockito;
import java.io.IOException;

public class NaturalKeyGroupingComparatorTest {
    @Test
    public void testCompare() {
        NaturalKeyGroupingComparator nkgc = new NaturalKeyGroupingComparator();
        CompositeKey ck = new CompositeKey("ILMN",1L);
        CompositeKey ckSameSymbolDifferentTimestamp = new CompositeKey("ILMN",3L);
        CompositeKey ckEarlierSymbolSameTimestamp = new CompositeKey("AAPL",1L);

        assertEquals(0, nkgc.compare(ck, ckSameSymbolDifferentTimestamp));
        assertEquals(0, nkgc.compare(ckSameSymbolDifferentTimestamp, ck));
        assertNotEquals(0, nkgc.compare(ckEarlierSymbolSameTimestamp, ck));
        assertTrue(nkgc.compare(ckEarlierSymbolSameTimestamp, ck) < 0);
        assertTrue(nkgc.compare(ck, ckEarlierSymbolSameTimestamp) > 0);
    }
}
