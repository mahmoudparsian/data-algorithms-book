package org.dataalgorithms.chap02.mapreduce;

import org.apache.hadoop.io.LongWritable;
import org.dataalgorithms.util.DateUtil;
import org.apache.hadoop.io.Text;

import static org.junit.Assert.*;
import org.junit.Test;
import org.mockito.Mockito;
import java.io.IOException;

import java.util.List;

public class SecondarySortReducerTest {
    @Test
    public void reduceTest() throws IOException, InterruptedException {
        SecondarySortReducer ssr = new SecondarySortReducer();
        SecondarySortReducer.Context mockContext = Mockito.mock();
        // TODO - replace by timezone insensitive representation
        long ts1 = DateUtil.getDate("2026-01-01").getTime();
        long ts2 = DateUtil.getDate("2026-01-02").getTime();
        long ts3 = DateUtil.getDate("2026-01-03").getTime();
        long ts4 = DateUtil.getDate("2026-01-04").getTime();
        CompositeKey compositeKey = new CompositeKey("ILMN", ts1);

        List<NaturalValue> values = List.of(new NaturalValue(ts1, 0.0), new NaturalValue(ts2, 0.0), new NaturalValue(ts3, 10.0), new NaturalValue(ts4, 20.0));
        ssr.reduce(compositeKey, values, mockContext);
        Mockito.verify(mockContext).write(new Text("ILMN"), new Text("(2026-01-01,0.0)(2026-01-02,0.0)(2026-01-03,10.0)(2026-01-04,20.0)"));
    }
}
