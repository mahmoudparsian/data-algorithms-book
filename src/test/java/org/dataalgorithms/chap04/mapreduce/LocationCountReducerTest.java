package org.dataalgorithms.chap04.mapreduce;

import org.junit.Test;
import org.mockito.Mockito;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.LongWritable;

import java.util.List;
import java.io.IOException;

public class LocationCountReducerTest {
    @Test
    public void testReduce() throws IOException, InterruptedException  {
        LocationCountReducer reducer = new LocationCountReducer();
        LocationCountReducer.Context mockContext = Mockito.mock();

        Text productId = new Text("someProduct");
        List<Text> locations = List.of(new Text("someLocation"), new Text("someOtherLocation"));
        reducer.reduce(productId, locations, mockContext);

        Mockito.verify(mockContext).write(productId, new LongWritable(2L));
    }
}
