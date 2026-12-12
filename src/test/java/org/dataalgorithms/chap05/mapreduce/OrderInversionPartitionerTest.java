package org.dataalgorithms.chap05.mapreduce;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

import org.apache.hadoop.io.IntWritable;

public class OrderInversionPartitionerTest {
    @Test
    public void testGetPartition() {
        OrderInversionPartitioner oip = new OrderInversionPartitioner();
        PairOfWords powMarginal = new PairOfWords("word", "*");
        PairOfWords powWordNeighbor = new PairOfWords("word", "otherword");
        PairOfWords powWordNeighbor2 = new PairOfWords("word", "someotherword");
        PairOfWords pow2Marginal = new PairOfWords("someword", "*");
        PairOfWords pow2WordNeighbor = new PairOfWords("someword", "otherword");
        PairOfWords pow2WordNeighbor2 = new PairOfWords("someword", "someotherword");

        IntWritable irrelevantValue = new IntWritable(1);

        int p1 = oip.getPartition(powMarginal, irrelevantValue, 20);
        int p2 = oip.getPartition(powWordNeighbor, irrelevantValue, 20);
        int p3 = oip.getPartition(powWordNeighbor2, irrelevantValue, 20);        
        int p4 = oip.getPartition(pow2Marginal, irrelevantValue, 20);
        int p5 = oip.getPartition(pow2WordNeighbor, irrelevantValue, 20);
        int p6 = oip.getPartition(pow2WordNeighbor2, irrelevantValue, 20);

        assertEquals(p1, p2);
        assertEquals(p1, p3);
        assertEquals(p4, p5);
        assertEquals(p4, p6);
        assertNotEquals(p1, p4);
        assertNotEquals(p2, p5);
        assertNotEquals(p3, p6);
    }
}
