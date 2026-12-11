package org.dataalgorithms.chap05.mapreduce;

import org.apache.hadoop.io.IntWritable;
import java.io.IOException;

import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;
import java.io.IOException;

class TestableRelativeFrequencyCombiner extends RelativeFrequencyCombiner {
    @Override
    public void reduce(PairOfWords key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
        super.reduce(key, values, context);
    }
}

public class RelativeFrequencyCombinerTest {
    @Test
    public void testReduce() throws IOException, InterruptedException {
        TestableRelativeFrequencyCombiner rfc = new TestableRelativeFrequencyCombiner();
        TestableRelativeFrequencyCombiner.Context mockContext = Mockito.mock();

        PairOfWords key = new PairOfWords("word", "*");
        List<IntWritable> values = List.of(new IntWritable(1), new IntWritable(2), new IntWritable(1));

        rfc.reduce(key, values, mockContext);

        Mockito.verify(mockContext).write(key, new IntWritable(4));
    }
}
