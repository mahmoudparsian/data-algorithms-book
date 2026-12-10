package org.dataalgorithms.chap01.mapreduce;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;

import static org.junit.Assert.*;
import org.junit.Test;
import org.junit.Before;
import org.mockito.Mockito;
import java.io.IOException;

class TestableSecondarySortMapper extends SecondarySortMapper {
    public void map(LongWritable key, Text value, Context context) 
        throws IOException, InterruptedException {
        super.map(key, value, context);
    }
}

public class SecondarySortMapperTest {
    @Test
    public void testMap() throws IOException, InterruptedException {
        TestableSecondarySortMapper tssm = new TestableSecondarySortMapper();
        TestableSecondarySortMapper.Context mockContext = Mockito.mock();

        LongWritable key = new LongWritable();
        Text value = new Text("2000,12,04,10");
        tssm.map(key, value, mockContext);
        
        DateTemperaturePair pair = new DateTemperaturePair();
        pair.setYearMonth("200012");
        pair.setDay("04");
        pair.setTemperature(Integer.parseInt("10"));

        Mockito.verify(mockContext).write(pair, new Text("10"));
    }
}
