import java.io.IOException;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/*
 * Job 2 reducer: writes each event once (the Distinct pattern).
 *
 *   input   key = "user_id,item_id,timestamp", values = one NullWritable per copy
 *   output  the key once, as the clean record
 *
 * The shuffle groups equal keys, so all copies of one event (same user, same video, same
 * second) arrive in one reduce call. Writing the key once keeps one copy; the other
 * copies are counted as removed duplicates. Since the record is the key itself, every
 * copy would give the same output line, so it does not matter which copy is "kept".
 *
 * Likes of the same video at different seconds have different keys, so they are kept:
 * they are separate actions.
 */
public class CleanReducer extends Reducer<Text, NullWritable, Text, NullWritable> {

  @Override
  public void reduce(Text key, Iterable<NullWritable> values, Context context)
      throws IOException, InterruptedException {
    long copies = 0;
    for (NullWritable ignored : values) {
      copies++;
    }
    context.write(key, NullWritable.get());
    context.getCounter(CleanDriver.CleanCounter.OUTPUT_RECORDS).increment(1);
    context.getCounter(CleanDriver.CleanCounter.DUPLICATE_EVENTS_REMOVED).increment(copies - 1);
  }
}
