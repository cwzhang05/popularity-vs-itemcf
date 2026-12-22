import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/*
 * Job 1, stage 1 reducer and combiner: adds up the counts of one key (word count).
 *
 *   input   key = "column<TAB>value", values = 1, 1, 1, ... (or partial sums from the combiner)
 *   output  key = "column<TAB>value", value = total count
 *
 * The same class is also set as the combiner. That is allowed because its input and output
 * types are the same (Text, LongWritable) and addition is associative and commutative:
 * (1 + 1) + (1 + 1 + 1) gives the same total as adding the five 1s directly. The combiner
 * runs on each map task's own output, so instead of 11.8 million pairs ("is_like<TAB>0", 1)
 * each map task sends only one pair with its partial sum.
 */
public class SumReducer extends Reducer<Text, LongWritable, Text, LongWritable> {

  private final LongWritable result = new LongWritable();

  @Override
  public void reduce(Text key, Iterable<LongWritable> values, Context context)
      throws IOException, InterruptedException {
    long sum = 0;
    for (LongWritable v : values) {
      sum += v.get();
    }
    result.set(sum);
    context.write(key, result);
  }
}
