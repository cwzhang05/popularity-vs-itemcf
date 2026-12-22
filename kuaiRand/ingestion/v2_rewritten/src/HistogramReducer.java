import java.io.IOException;
import java.util.TreeMap;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/*
 * Job 3, stage 2 reducer: one reduce call per key.
 *
 *   TIME_MIN / TIME_MAX       -> the first / last event, in seconds and as China time
 *   user_history_length       -> distribution of the number of interactions per user
 *   item_popularity           -> distribution of the number of interactions per video
 *
 * For the two distributions the values are first collected into a count table
 * (history length -> number of users with that length), the Method 2 data structure of
 * the lecture. 1,000 users have at most 1,000 different lengths, and 4.4 million videos
 * have only 585 different popularities, so the tables are small even when the input is
 * large. CountTableStats then computes the statistics from the table.
 */
public class HistogramReducer extends Reducer<Text, LongWritable, Text, Text> {

  // History lengths the project evaluates are 1, 3, 5 and 10; 20, 50 and 100 show the tail.
  private static final long[] THRESHOLDS = {1, 3, 5, 10, 20, 50, 100};

  @Override
  public void reduce(Text key, Iterable<LongWritable> values, Context context)
      throws IOException, InterruptedException {
    String k = key.toString();

    // ---- Time range: the smallest TIME_MIN and the largest TIME_MAX.
    if (k.equals("TIME_MIN") || k.equals("TIME_MAX")) {
      long seconds = EntityCountCombiner.combine(k, values);
      context.write(key, new Text(seconds + "\t" + KuaiRandSchema.readable(seconds)));
      return;
    }

    // ---- Distribution: build the count table, e.g. {1=12, 2=7, ...} means 12 users have
    // one like, 7 users have two likes, and so on.
    TreeMap<Long, Long> table = new TreeMap<Long, Long>();
    for (LongWritable v : values) {
      long length = v.get();
      Long old = table.get(length);
      table.put(length, old == null ? 1L : old + 1L);
    }

    // n = number of users (or videos); total = their interactions added up
    long n = CountTableStats.total(table);
    context.write(key, new Text(String.format(
        "n=%d\ttotal=%d\tmin=%d\tp25=%d\tmedian=%d\tp75=%d\tp90=%d\tmax=%d"
            + "\tmean=%.3f\tstddev=%.3f\tgini=%.4f",
        n, CountTableStats.sum(table), table.firstKey(),
        CountTableStats.percentile(table, 0.25), CountTableStats.percentile(table, 0.50),
        CountTableStats.percentile(table, 0.75), CountTableStats.percentile(table, 0.90),
        table.lastKey(), CountTableStats.mean(table), CountTableStats.stdDev(table),
        CountTableStats.gini(table))));

    // How many users (videos) have at least 1, 3, 5, ... interactions, and what share.
    for (long threshold : THRESHOLDS) {
      long atLeast = CountTableStats.countAtLeast(table, threshold);
      context.write(new Text(k + "_at_least_" + threshold),
          new Text(String.format("%d\t%.2f%%", atLeast, 100.0 * atLeast / n)));
    }
  }
}
