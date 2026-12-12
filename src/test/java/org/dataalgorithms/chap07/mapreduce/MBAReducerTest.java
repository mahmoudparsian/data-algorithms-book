package org.dataalgorithms.chap07.mapreduce;

import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.IntWritable;

import java.util.List;
import org.junit.Test;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class MBAReducerTest {
    @Test
    public void testReduce() throws IOException, InterruptedException {
       MBAReducer reducer = new MBAReducer();
       MBAReducer.Context mockContext = Mockito.mock();

       Text key = new Text("[butter, coffee]");
       List<IntWritable> values = List.of(new IntWritable(1), new IntWritable(1), new IntWritable(1));
       reducer.reduce(key, values, mockContext);

       Mockito.verify(mockContext).write(key, new IntWritable(3));
    }
}
