package org.dataalgorithms.chap05.mapreduce;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.DoubleWritable;
import java.io.IOException;
import java.util.List;
import java.util.ArrayList;

import static org.junit.Assert.*;
//import static org.hamcrest.Matchers.*;
import org.junit.Test;
import org.junit.Before;
import org.mockito.Mockito;
class TestableRelativeFrequencyReducer extends RelativeFrequencyReducer {
    public void reduce(PairOfWords key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
        super.reduce(key, values, context);
    }

    // expose total count so it can be checked in the test
    public int getTotalCount(Iterable<IntWritable> values) {
        return super.getTotalCount(values);
    }
}

public class RelativeFrequencyReducerTest {

    @Test
    public void getTotalCountTest() {
        TestableRelativeFrequencyReducer rfr = new TestableRelativeFrequencyReducer();
        List<IntWritable> l = List.of(new IntWritable(1), new IntWritable(2), new IntWritable(3), new IntWritable(4));
        assertEquals(rfr.getTotalCount(l), 10); // 1 + 2 + 3 + 4 == 10
    }

    @Test
    public void reduceTest() throws IOException, InterruptedException {
        TestableRelativeFrequencyReducer rfr = new TestableRelativeFrequencyReducer();

        TestableRelativeFrequencyReducer.Context mockContext = Mockito.mock();

        List<IntWritable> values = List.of(new IntWritable(1), new IntWritable(1));
        PairOfWords keyMarginal = new PairOfWords("w1", "*");
        rfr.reduce(keyMarginal, values, mockContext);

        PairOfWords key = new PairOfWords("w1", "w2");
        rfr.reduce(key, List.of(new IntWritable(1)), mockContext);
        Mockito.verify(mockContext).write(key, new DoubleWritable(0.5));

        key = new PairOfWords("w1", "w3");
        rfr.reduce(key, List.of(new IntWritable(1)), mockContext);
        Mockito.verify(mockContext).write(key, new DoubleWritable(0.5));
    }
}
