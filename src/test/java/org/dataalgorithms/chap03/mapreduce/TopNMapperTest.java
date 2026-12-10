package org.dataalgorithms.chap03.mapreduce;

import static org.junit.Assert.*;
import org.junit.Test;
import org.mockito.Mockito;
import org.mockito.InOrder;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;

import org.dataalgorithms.util.Pair;

import java.io.IOException;

class TestableTopNMapper extends TopNMapper {
    @Override
    public void map(Text key, IntWritable value, Context context) throws IOException, InterruptedException {
        super.map(key, value, context);
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        super.cleanup(context);
    }
}

public class TopNMapperTest {
    @Test
    public void testMap() throws IOException, InterruptedException {
        TestableTopNMapper mapper = new TestableTopNMapper();
        TopNMapper.Context mockContext = Mockito.mock();
        /*
          cat1,12
          cat2,13
          cat3,14
          catkilo,1000 // put this further up to check the sorting
          cat4,15
          cat5,10
          cat100,100
          cat200,200
          cat2000,2000 // put this in the middle to check the sorting
          cat300,300
          cat001,1
          cat67,67
          cat22,22
          cat23,23
          cat1000,1000
          cat1k,1000
        */
        // more than 10 key value pairs
        Text key = new Text("cat1");
        IntWritable value = new IntWritable(12);
        mapper.map(key, value, mockContext);
        key = new Text("cat2");
        value = new IntWritable(13);
        mapper.map(key, value, mockContext);
        key = new Text("cat3");
        value = new IntWritable(14);
        mapper.map(key, value, mockContext);
        key = new Text("catkilo");
        value = new IntWritable(1000);
        mapper.map(key, value, mockContext);
        key = new Text("cat4");
        value = new IntWritable(15);
        mapper.map(key, value, mockContext);
        key = new Text("cat5");
        value = new IntWritable(10);
        mapper.map(key, value, mockContext);
        key = new Text("cat100");
        value = new IntWritable(100);
        mapper.map(key, value, mockContext);
        key = new Text("cat200");
        value = new IntWritable(200);
        mapper.map(key, value, mockContext);
        key = new Text("cat2000");
        value = new IntWritable(2000);
        mapper.map(key, value, mockContext);
        key = new Text("cat300");
        value = new IntWritable(300);
        mapper.map(key, value, mockContext);
        key = new Text("cat001");
        value = new IntWritable(1);
        mapper.map(key, value, mockContext);
        key = new Text("cat67");
        value = new IntWritable(67);
        mapper.map(key, value, mockContext);
        key = new Text("cat22");
        value = new IntWritable(22);
        mapper.map(key, value, mockContext);
        key = new Text("cat23");
        value = new IntWritable(23);
        mapper.map(key, value, mockContext);
        key = new Text("cat1000");
        value = new IntWritable(1000);
        mapper.map(key, value, mockContext);
        key = new Text("cat1k");
        value = new IntWritable(1000);
        mapper.map(key, value, mockContext);

        mapper.cleanup(mockContext);

        /*
          22--cat22
          23--cat23
          67--cat67
          100--cat100
          200--cat200
          300--cat300
          1000--cat1000
          1000--cat1k
          1000--catkilo
          2000--cat2000
        */
        InOrder inOrderMockContext = Mockito.inOrder(mockContext);
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat22,22"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat23,23"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat67,67"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat100,100"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat200,200"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat300,300"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat1000,1000"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat1k,1000"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("catkilo,1000"));
        inOrderMockContext.verify(mockContext).write(NullWritable.get(), new Text("cat2000,2000"));
        // ones which should NOT be included
        Mockito.verify(mockContext, Mockito.never()).write(NullWritable.get(), new Text("cat1,12"));
        Mockito.verify(mockContext, Mockito.never()).write(NullWritable.get(), new Text("cat2,13"));
        Mockito.verify(mockContext, Mockito.never()).write(NullWritable.get(), new Text("cat3,14"));
        Mockito.verify(mockContext, Mockito.never()).write(NullWritable.get(), new Text("cat4,15"));
        Mockito.verify(mockContext, Mockito.never()).write(NullWritable.get(), new Text("cat5,10"));
        Mockito.verify(mockContext, Mockito.never()).write(NullWritable.get(), new Text("cat001,1"));
    }
}
