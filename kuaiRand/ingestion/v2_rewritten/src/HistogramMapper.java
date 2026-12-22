import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/*
 * Job 3, stage 2 mapper: regroups the stage-1 lines into four keys.
 *
 *   input   "U|17<TAB>5482", "I|554434<TAB>3", "TIME_MIN<TAB>1649340003", ...
 *   output  ("user_history_length", 5482)  one pair per user
 *           ("item_popularity", 3)         one pair per video
 *           ("TIME_MIN", 1649340003) and ("TIME_MAX", ...) passed through
 *
 * All history lengths now share one key, so one reduce call sees the history length of
 * every user and can compute their median, quartiles and Gini coefficient.
 */
public class HistogramMapper extends Mapper<LongWritable, Text, Text, LongWritable> {

  private final Text outKey = new Text();
  private final LongWritable outValue = new LongWritable();

  @Override
  public void map(LongWritable key, Text value, Context context)
      throws IOException, InterruptedException {
    String[] parts = value.toString().split("\t");
    if (parts.length != 2) {
      return; // not a stage-1 line
    }
    String k = parts[0];
    if (k.startsWith("U|")) {
      outKey.set("user_history_length");
    } else if (k.startsWith("I|")) {
      outKey.set("item_popularity");
    } else {
      outKey.set(k); // TIME_MIN or TIME_MAX
    }
    outValue.set(Long.parseLong(parts[1]));
    context.write(outKey, outValue);
  }
}
