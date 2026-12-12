package org.dataalgorithms.chap01.mapreduce;

import org.apache.hadoop.io.Text;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import org.junit.Test;
import org.mockito.Mockito;

public class DateTemperaturePartitionerTest {
    @Test
    public void testGetPartition() {
        Text someText = new Text();
        DateTemperaturePartitioner dtp = new DateTemperaturePartitioner();
        DateTemperaturePair pair = new DateTemperaturePair("202601","01", 1);
        DateTemperaturePair pairSameYearMonthDifferentDay = new DateTemperaturePair("202601","02", 1);
        DateTemperaturePair pairSameYearDifferentMonth = new DateTemperaturePair("202602","01", 1);
        DateTemperaturePair pairDifferentYearSameMonth = new DateTemperaturePair("202501","01", 1);

        int partition1 = dtp.getPartition(pair, someText, 20);
        int partition2 = dtp.getPartition(pairSameYearMonthDifferentDay, someText, 20);
        int partition3 = dtp.getPartition(pairSameYearDifferentMonth, someText, 20);
        int partition4 = dtp.getPartition(pairDifferentYearSameMonth, someText, 20);

        assertEquals(partition1, partition2);
        assertNotEquals(partition1, partition3);
        assertNotEquals(partition1, partition4);
    }
}
