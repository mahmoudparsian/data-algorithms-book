package org.dataalgorithms.chap07.mapreduce;

import java.util.List;
import org.junit.Test;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.IntWritable;

import java.io.IOException;

class TestableMBAMapper extends MBAMapper {
    public static List<String> convertItemsToList(String line) {
        return MBAMapper.convertItemsToList(line);
    }
    // generateMapperOutput must be exposed here as well
}

public class MBAMapperTest {
   @Test
   public void testConvertItemsToListHandlesNullOrEmpty() {
       assertEquals(null, TestableMBAMapper.convertItemsToList(null));
       assertEquals(null, TestableMBAMapper.convertItemsToList(""));
   }

   @Test
   public void testConvertItemsToListHandles() {
       List<String> results = TestableMBAMapper.convertItemsToList("crackers,coke, butter,coffee ");
       assertEquals(List.of("crackers", "coke", "butter", "coffee"), results);
   }

   @Test
   public void testMap() throws IOException, InterruptedException {
       TestableMBAMapper mapper = new TestableMBAMapper();
       mapper.numberOfPairs = 2;
       TestableMBAMapper.Context mockContext = Mockito.mock();

       LongWritable key = new LongWritable(1L); // meaningless, system generated key
       Text value = new Text("crackers,coke,butter,coffee");
       mapper.map(key, value, mockContext);

       Mockito.verify(mockContext).write(new Text("[butter, coffee]"), new IntWritable(1));
       Mockito.verify(mockContext).write(new Text("[butter, coke]"), new IntWritable(1));
       Mockito.verify(mockContext).write(new Text("[butter, crackers]"), new IntWritable(1));
       Mockito.verify(mockContext).write(new Text("[coffee, coke]"), new IntWritable(1));
       Mockito.verify(mockContext).write(new Text("[coffee, crackers]"), new IntWritable(1));
       Mockito.verify(mockContext).write(new Text("[coke, crackers]"), new IntWritable(1));
   }
}
