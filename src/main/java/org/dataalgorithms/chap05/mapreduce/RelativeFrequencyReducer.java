package org.dataalgorithms.chap05.mapreduce;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

/**
 * RelativeFrequencyReducer implements the reduce() function for Relative Frequency of words.
 *
 * @author Mahmoud Parsian
 *
 */
public class RelativeFrequencyReducer
        extends Reducer<PairOfWords, IntWritable, PairOfWords, DoubleWritable> {

    private double totalCount = 0;
    private final DoubleWritable relativeCount = new DoubleWritable();
    private String currentWord = "NOT_DEFINED";

    @Override
    protected void reduce(PairOfWords key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {
        // marginal "*" neighbor should be processed before any of the other neighbors, ensuring the word and marginal count is set for use as a denominator of neighbor counts
        if (key.getNeighbor().equals("*")) {
            if (key.getWord().equals(currentWord)) {
                // current word and "*" neighbor implies same marginal key has been seen twice, which will not usually happen in the reducer (already grouped)
                // e.g. new PairOfWords("w1", "*") sets currentWord to "w1", seeing "*" again with the same work implies the key `new PairOfWords("w1", "*")` was seen a second time
                // if it does happen, we should sum the two occurrences of the key
                totalCount += getTotalCount(values);
            } else {
                currentWord = key.getWord();
                totalCount = getTotalCount(values);
            }
        } else {
            int count = getTotalCount(values);
            relativeCount.set((double) count / totalCount);
            context.write(key, relativeCount);
        }

    }

    protected int getTotalCount(Iterable<IntWritable> values) {
        int sum = 0;
        for (IntWritable value : values) {
            sum += value.get();
        }
        return sum;
    }
}
