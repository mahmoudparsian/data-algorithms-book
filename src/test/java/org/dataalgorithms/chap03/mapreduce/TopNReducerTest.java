package org.dataalgorithms.chap03.mapreduce;

import org.junit.Test;
import org.mockito.Mockito;
import org.mockito.InOrder;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import java.util.List;

import java.io.IOException;

class TestableTopNReducer extends TopNReducer {
    public void setup(Context context) 
        throws IOException, InterruptedException {
        super.setup(context);
    }
}

public class TopNReducerTest {
    @Test
    public void testReduce() throws IOException, InterruptedException {
        TestableTopNReducer tnr = new TestableTopNReducer();
        TestableTopNReducer.Context mockContext = Mockito.mock();
        InOrder inOrderMockContext = Mockito.inOrder(mockContext);

        NullWritable key = NullWritable.get();
        // also includes extra values
        List<Text> values = List.of(new Text("cat22,22"),new Text("cat1,12"),new Text("cat2,13"),new Text("cat3,14"),new Text("cat4,15"),new Text("cat5,10"),new Text("cat23,23"),new Text("cat67,67"),new Text("cat100,100"),new Text("cat200,200"),new Text("cat300,300"),new Text("cat1000,1000"),new Text("cat1k,1000"),new Text("catkilo,1000"),new Text("cat2000,2000"),new Text("cat001,1"));

        tnr.reduce(key, values, mockContext);
        inOrderMockContext.verify(mockContext).write(new IntWritable(2000), new Text("cat2000"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(1000), new Text("catkilo"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(1000), new Text("cat1k"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(1000), new Text("cat1000"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(300), new Text("cat300"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(200), new Text("cat200"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(100), new Text("cat100"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(67), new Text("cat67"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(23), new Text("cat23"));
        inOrderMockContext.verify(mockContext).write(new IntWritable(22), new Text("cat22"));
        // ones which should NOT be included
        Mockito.verify(mockContext, Mockito.never()).write(new IntWritable(12), new Text("cat1"));
        Mockito.verify(mockContext, Mockito.never()).write(new IntWritable(13), new Text("cat2"));
        Mockito.verify(mockContext, Mockito.never()).write(new IntWritable(14), new Text("cat3"));
        Mockito.verify(mockContext, Mockito.never()).write(new IntWritable(15), new Text("cat4"));
        Mockito.verify(mockContext, Mockito.never()).write(new IntWritable(10), new Text("cat5"));
        Mockito.verify(mockContext, Mockito.never()).write(new IntWritable(1), new Text("cat001"));
    }

    // TODO test TopNReducer.setup
}
