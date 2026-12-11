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

public class LeftJoinUserMapperTest {
    @Test
    public void testMap() throws IOException, InterruptedException {
        LeftJoinUserMapper mapper = new LeftJoinUserMapper();
        LeftJoinUserMapper.Context mockContext = Mockito.mock();

        LongWritable lw = new LongWritable(1L); // ignored
        Text value = new Text("someUser\tsomeLocation");

        mapper.map(lw, value, mockContext);
        Mockito.verify(mockContext).write(new PairOfStrings("someUser", "1"), new PairOfStrings("L", "someLocation"));
    }
}
