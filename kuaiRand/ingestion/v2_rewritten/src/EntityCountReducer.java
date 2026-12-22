import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/*
 * Job 3, stage 1 reducer: one reduce call per distinct key.
 *
 *   input   key = "U|user", "I|item", "P|user,item", "E|user,item,second", "TIME_MIN" or
 *           "TIME_MAX"; values = 1s or partial results from the combiner
 *   output  only users, items and the time range, e.g. "U|17<TAB>5482" (input of stage 2)
 *
 * Because every distinct key gets exactly one reduce call, counting the calls counts the
 * distinct keys: one call with a "U|" key = one distinct user. The pairs and events are
 * needed only as totals, so they are counted with counters and not written out
 * (11 million event lines would be large and useless for stage 2).
 */
public class EntityCountReducer extends Reducer<Text, LongWritable, Text, LongWritable> {

  private final LongWritable result = new LongWritable();

  @Override
  public void reduce(Text key, Iterable<LongWritable> values, Context context)
      throws IOException, InterruptedException {
    String k = key.toString();
    long n = EntityCountCombiner.combine(k, values);

    if (k.startsWith("U|")) {
      // one distinct user with n interactions
      context.getCounter(EntityProfileDriver.EntityCounter.USERS).increment(1);
      result.set(n);
      context.write(key, result);
    } else if (k.startsWith("I|")) {
      // one distinct video with n interactions
      context.getCounter(EntityProfileDriver.EntityCounter.ITEMS).increment(1);
      result.set(n);
      context.write(key, result);
    } else if (k.startsWith("P|")) {
      // one distinct (user, video) pair; n > 1 means the user met the video again later
      context.getCounter(EntityProfileDriver.EntityCounter.DISTINCT_USER_ITEM_PAIRS).increment(1);
      if (n > 1) {
        context.getCounter(EntityProfileDriver.EntityCounter.REPEATED_USER_ITEM_PAIRS).increment(1);
      }
    } else if (k.startsWith("E|")) {
      // one distinct event; its n - 1 extra copies are duplicates
      context.getCounter(EntityProfileDriver.EntityCounter.DISTINCT_EVENTS).increment(1);
      context.getCounter(EntityProfileDriver.EntityCounter.DUPLICATE_EVENTS).increment(n - 1);
    } else {
      // TIME_MIN or TIME_MAX: the first or last event, in Unix seconds
      result.set(n);
      context.write(key, result);
    }
  }
}
