package org.dataalgorithms.chap04.mapreduce;

import org.apache.hadoop.io.Text;
import edu.umd.cloud9.io.pair.PairOfStrings;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import org.junit.Test;
import org.mockito.Mockito;

public class SecondarySortPartitionerTest {
    @Test
    public void testGetPartition() {
       SecondarySortPartitioner ssp = new SecondarySortPartitioner();

       PairOfStrings psSomeUser1UserMapperKey = new PairOfStrings("someUser1", "1");
       PairOfStrings psSameUser1TransactionMapperKey = new PairOfStrings("someUser1", "2");
       PairOfStrings psSomeUser2UserMapperKey = new PairOfStrings("someUser2", "1");
       PairOfStrings psSameUser2TransactionMapperKey = new PairOfStrings("someUser2", "2");
       Object irrelevantValue = new Object();

       int psSomeUser1UserMapperKeyPartition = ssp.getPartition(psSomeUser1UserMapperKey, irrelevantValue, 20);
       int psSomeUser1TransactionMapperKeyPartition = ssp.getPartition(psSameUser1TransactionMapperKey, irrelevantValue, 20);
       int psSomeUser2UserMapperKeyPartition = ssp.getPartition(psSomeUser2UserMapperKey, irrelevantValue, 20);
       int psSomeUser2TransactionMapperKeyPartition = ssp.getPartition(psSameUser2TransactionMapperKey, irrelevantValue, 20);

       assertEquals(psSomeUser1UserMapperKeyPartition, psSomeUser1TransactionMapperKeyPartition);
       assertEquals(psSomeUser2UserMapperKeyPartition, psSomeUser2TransactionMapperKeyPartition);
       assertNotEquals(psSomeUser1UserMapperKeyPartition, psSomeUser2UserMapperKeyPartition);
       assertNotEquals(psSomeUser1TransactionMapperKeyPartition, psSomeUser2TransactionMapperKeyPartition);
    }

}
