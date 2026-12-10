package org.dataalgorithms.chap02.mapreduce;

import org.apache.hadoop.io.LongWritable;
import org.dataalgorithms.util.DateUtil;
import org.apache.hadoop.io.Text;

import static org.junit.Assert.*;
import org.junit.Test;
import org.mockito.Mockito;
import java.io.IOException;

public class SecondarySortMapperTest {
    @Test
    public void secondarySortMapperTest() throws IOException, InterruptedException {
        SecondarySortMapper ssm = new SecondarySortMapper();
        SecondarySortMapper.Context mockContext = Mockito.mock();
        LongWritable key = new LongWritable();
        Text value = new Text("ILMN,2013-12-05,97.65");
        ssm.map(key, value, mockContext);
        // TODO - ensure/update to be timezone invariant
        long timestamp = DateUtil.getDate("2013-12-05").getTime();
        NaturalValue expectedReducerValue = new NaturalValue(timestamp, Double.parseDouble("97.65"));
        CompositeKey expectedReducerKey = new CompositeKey("ILMN", timestamp);
        Mockito.verify(mockContext).write(expectedReducerKey, expectedReducerValue);
    }
}
