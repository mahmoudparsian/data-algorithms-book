package org.dataalgorithms.chap04.mapreduce;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.LongWritable;
import org.apache.commons.lang.StringUtils;
import edu.umd.cloud9.io.pair.PairOfStrings;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;

public class LeftJoinTransactionMapperTest {
    @Test
    public void testMap() throws IOException, InterruptedException {
        LeftJoinTransactionMapper mapper = new LeftJoinTransactionMapper();
        LeftJoinTransactionMapper.Context mockContext = Mockito.mock();

        LongWritable lw = new LongWritable(1L); // ignored
        Text value = new Text("someTransaction\tsomeProduct\tsomeUser\t1\t300");

        mapper.map(lw, value, mockContext);
        Mockito.verify(mockContext).write(new PairOfStrings("someUser", "2"), new PairOfStrings("P", "someProduct"));
    }
}
