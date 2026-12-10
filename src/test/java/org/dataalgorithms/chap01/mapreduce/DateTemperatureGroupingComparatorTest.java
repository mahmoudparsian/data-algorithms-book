package org.dataalgorithms.chap01.mapreduce;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import org.junit.Test;

import org.apache.hadoop.io.WritableComparable;

public class DateTemperatureGroupingComparatorTest {
    @Test
    public void testCompare() {
        DateTemperatureGroupingComparator dtgc = new DateTemperatureGroupingComparator();
        WritableComparable dtp = new DateTemperaturePair("202601", "01", 10);
        WritableComparable dtpSameYearMonthDifferentDay = new DateTemperaturePair("202601", "02", 10);
        WritableComparable dtpSameYearDifferentMonth = new DateTemperaturePair("202602", "01", 10);
        WritableComparable dtpDifferentYearSameMonth = new DateTemperaturePair("202701", "01", 10);

        assertEquals(0, dtgc.compare(dtp, dtp));
        assertEquals(0, dtgc.compare(dtp, dtpSameYearMonthDifferentDay));
        assertEquals(0, dtgc.compare(dtpSameYearMonthDifferentDay, dtp));
        assertEquals(-1, dtgc.compare(dtp, dtpSameYearDifferentMonth));
        assertEquals(1, dtgc.compare(dtpSameYearDifferentMonth, dtp));
        assertEquals(-1, dtgc.compare(dtp, dtpDifferentYearSameMonth));
        assertEquals(1, dtgc.compare(dtpDifferentYearSameMonth, dtp));
    }
}
