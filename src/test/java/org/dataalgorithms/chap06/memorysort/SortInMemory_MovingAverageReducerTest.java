package org.dataalgorithms.chap06.memorysort;

import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.dataalgorithms.util.DateUtil;
import org.dataalgorithms.chap06.TimeSeriesData;
import java.util.Date;

import java.util.List;

import java.io.IOException;

public class SortInMemory_MovingAverageReducerTest {
    @Test
    public void testReduce() throws IOException, InterruptedException {
        SortInMemory_MovingAverageReducer reducer = new SortInMemory_MovingAverageReducer();
        SortInMemory_MovingAverageReducer.Context mockContext = Mockito.mock();

        Text key = new Text("AAPL");
        List<TimeSeriesData> values = List.of( // todo unsort as reducer should sort
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-03","483.41"),
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-04","483.03"),
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-07","487.75"),
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-08","480.94"),
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-09","486.59"),
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-10","489.41"), // not real prices
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-11","488.03"),
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-14","490.75"),
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-15","490.94"),
                                              getTimeSeriesDataFromDateAndPriceStrings("2013-10-16","489.59")
                                      );
        reducer.reduce(key, values, mockContext);

        Mockito.verify(mockContext).write(key, new Text("2013-10-09" + "," + 484.34400000000005));
        Mockito.verify(mockContext).write(key, new Text("2013-10-10" + "," + 485.54400000000004));
        Mockito.verify(mockContext).write(key, new Text("2013-10-11" + "," + 486.54400000000004));
        Mockito.verify(mockContext).write(key, new Text("2013-10-14" + "," + 487.14400000000006));
        Mockito.verify(mockContext).write(key, new Text("2013-10-15" + "," + 489.14400000000006));
        Mockito.verify(mockContext).write(key, new Text("2013-10-16" + "," + 489.744));
    }

    private TimeSeriesData getTimeSeriesDataFromDateAndPriceStrings(String dateString, String priceString) {
        Date date = DateUtil.getDate(dateString);
        return new TimeSeriesData(date.getTime(), Double.parseDouble(priceString));
    }
}
