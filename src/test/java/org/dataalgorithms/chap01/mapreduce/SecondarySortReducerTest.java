package org.dataalgorithms.chap01.mapreduce;

import static org.junit.Assert.*;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;
import java.io.IOException;
import org.apache.hadoop.io.Text;

class TestableSecondarySortReducer extends SecondarySortReducer {
    public void reduce(DateTemperaturePair key, Iterable<Text> values, Context context) 
            throws IOException, InterruptedException {
        super.reduce(key, values, context);
    }
}

public class SecondarySortReducerTest {
    @Test
    public void reduceTest() throws IOException, InterruptedException {
        TestableSecondarySortReducer tssr =  new TestableSecondarySortReducer();
        TestableSecondarySortReducer.Context mockContext = Mockito.mock();

        DateTemperaturePair key = new DateTemperaturePair("202601", "01", 10);
        Iterable<Text> values = List.of(new Text("1"), new Text("10"), new Text("2"), new Text("20"), new Text("3"), new Text("30"));

        tssr.reduce(key, values, mockContext);

        Mockito.verify(mockContext).write(new Text("202601"), new Text("1,10,2,20,3,30,"));
    }
}
