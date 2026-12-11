package org.dataalgorithms.chap04.mapreduce;

import org.apache.hadoop.io.Text;

import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;

public class LocationCountMapperTest {
    @Test
    public void testMap() throws IOException, InterruptedException {
        LocationCountMapper mapper = new LocationCountMapper();
        LocationCountMapper.Context mockContext = Mockito.mock();

        // LocationCountMapper is trivial
        // it just writes keys and values passed to it to the context

        // The output of the LeftJoinReducer is the input to the LocationCountMapper
        // and it should be (product, location) pairs.
        // See e.g. LeftJoinReducerTest .
        Text key = new Text("someProduct");
        Text value = new Text("someLocation");
        mapper.map(key, value, mockContext);
        
        Mockito.verify(mockContext).write(key, value);

        key = new Text("someOtherProduct");
        value = new Text("someOtherLocation");
        mapper.map(key, value, mockContext);
        
        Mockito.verify(mockContext).write(key, value);
    }
}
