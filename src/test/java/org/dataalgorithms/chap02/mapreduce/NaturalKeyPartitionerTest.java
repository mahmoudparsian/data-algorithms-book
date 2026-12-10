package org.dataalgorithms.chap02.mapreduce;

import static org.junit.Assert.*;
import org.junit.Test;
import org.mockito.Mockito;

import org.dataalgorithms.util.DateUtil;

public class NaturalKeyPartitionerTest {
    @Test
    public void testGetPartition() {
        NaturalKeyPartitioner nkp = new NaturalKeyPartitioner();

        long ts1 = DateUtil.getDate("2026-01-01").getTime();
        long ts2 = DateUtil.getDate("2026-01-02").getTime();
        long ts3 = DateUtil.getDate("2026-01-03").getTime();
        long ts4 = DateUtil.getDate("2026-01-04").getTime();

        CompositeKey ck = new CompositeKey("ILMN",ts1);
        NaturalValue nv = new NaturalValue(ts1, 10.0);
        
        CompositeKey ckSameSymbolDifferentTimestamp = new CompositeKey("ILMN",ts2);
        NaturalValue nv2 = new NaturalValue(ts2, 10.0);

        CompositeKey ckEarlierSymbolSameTimestamp = new CompositeKey("AAPL",ts1);
        NaturalValue nv3 = new NaturalValue(ts1, 10.0);

        int p1 = nkp.getPartition(ck, nv, 20);
        int p2 = nkp.getPartition(ckSameSymbolDifferentTimestamp, nv2, 20);
        int p3 = nkp.getPartition(ckEarlierSymbolSameTimestamp, nv3, 20);

        assertEquals(p1, p2);
        assertNotEquals(p1, p3);
    }
}
