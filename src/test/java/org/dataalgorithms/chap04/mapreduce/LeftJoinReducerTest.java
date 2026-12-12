package org.dataalgorithms.chap04.mapreduce;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import edu.umd.cloud9.io.pair.PairOfStrings;
import java.util.Iterator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import org.junit.Test;
import org.mockito.Mockito;
import org.mockito.InOrder;

import java.util.List;

import java.io.IOException;

public class LeftJoinReducerTest {
       @Test
       public void testReduce() throws IOException, InterruptedException {
          LeftJoinReducer reducer = new LeftJoinReducer();
          LeftJoinReducer.Context mockContext = Mockito.mock();

          List<PairOfStrings> values = List.of(new PairOfStrings("L", "someLocation"), new PairOfStrings("P", "someProduct"), new PairOfStrings("P", "someOtherProduct"));
          PairOfStrings key = new PairOfStrings("someUser", "1");
          reducer.reduce(key, values, mockContext);

          InOrder inOrderMockContext = Mockito.inOrder(mockContext);
          inOrderMockContext.verify(mockContext).write(new Text("someProduct"), new Text("someLocation"));
          inOrderMockContext.verify(mockContext).write(new Text("someOtherProduct"), new Text("someLocation"));
       }
}
