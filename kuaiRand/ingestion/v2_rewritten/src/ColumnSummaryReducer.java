import java.io.IOException;
import java.util.TreeMap;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/*
 * Job 1, stage 2 reducer: one reduce call per column turns its value counts into statistics.
 *
 *   input   key = column, values = "value,count" for every distinct value of the column
 *   output  "STATS<TAB>column" with the statistics, and for columns with at most 40
 *           distinct values also one "DISTRIBUTION<TAB>column=value" line per value
 *
 * Two kinds of columns are treated differently:
 *
 * 1. user_id, video_id and time_ms are labels and timestamps, not quantities. The mean user
 *    ID means nothing, so for them we report only count, zeros, minimum, maximum and the
 *    number of distinct values. These can be updated one value at a time, so nothing is
 *    stored in memory (video_id alone has 4.4 million distinct values).
 *
 * 2. All other columns have at most about 250,000 distinct values. Their (value, count)
 *    pairs go into a TreeMap count table, and CountTableStats computes mean, standard
 *    deviation, mode and percentiles from it (Method 2 of the lecture's median example).
 */
public class ColumnSummaryReducer extends Reducer<Text, Text, Text, Text> {

  // Columns with at most this many distinct values get their full distribution printed.
  private static final int MAX_PRINTED_DISTINCT = 40;

  private static boolean isLabelColumn(String column) {
    return column.equals("user_id") || column.equals("video_id") || column.equals("time_ms");
  }

  @Override
  public void reduce(Text key, Iterable<Text> values, Context context)
      throws IOException, InterruptedException {
    String column = key.toString();
    if (isLabelColumn(column)) {
      summarizeLabelColumn(column, values, context);
    } else {
      summarizeNumberColumn(column, values, context);
    }
  }

  /*
   * IDs and timestamps: one pass over the values, keeping only running totals.
   * Every value arrives exactly once (stage 1 already added up its count).
   */
  private void summarizeLabelColumn(String column, Iterable<Text> values, Context context)
      throws IOException, InterruptedException {
    long count = 0;
    long distinct = 0;
    long zeros = 0;
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (Text t : values) {
      String[] pair = t.toString().split(",");
      long value = Long.parseLong(pair[0]);
      long n = Long.parseLong(pair[1]);
      count += n;
      distinct++;
      if (value == 0) {
        zeros += n;
      }
      min = Math.min(min, value);
      max = Math.max(max, value);
    }
    String out = "count=" + count + "\tzeros=" + zeros + "\tmin=" + min + "\tmax=" + max
        + "\tdistinct=" + distinct;
    if (column.equals("time_ms")) {
      // time_ms is in milliseconds; readable() expects seconds
      out += "\tfirst=" + KuaiRandSchema.readable(min / 1000) + "\tlast=" + KuaiRandSchema.readable(max / 1000);
    }
    context.write(new Text("STATS\t" + column), new Text(out));
  }

  /*
   * All other columns: build the count table, then compute the statistics from it.
   */
  private void summarizeNumberColumn(String column, Iterable<Text> values, Context context)
      throws IOException, InterruptedException {
    TreeMap<Long, Long> table = new TreeMap<Long, Long>();
    for (Text t : values) {
      String[] pair = t.toString().split(",");
      long value = Long.parseLong(pair[0]);
      long n = Long.parseLong(pair[1]);
      // each value should arrive once, but adding to an existing entry is safe either way
      Long old = table.get(value);
      table.put(value, old == null ? n : old + n);
    }

    long count = CountTableStats.total(table);
    Long zeroCount = table.get(0L);
    long zeros = zeroCount == null ? 0 : zeroCount;
    long mode = CountTableStats.mode(table);
    String out = String.format(
        "count=%d\tzeros=%d\tmin=%d\tmax=%d\tmean=%.4f\tstddev=%.4f\tdistinct=%d"
            + "\tmode=%d (x%d)\tp25=%d\tmedian=%d\tp75=%d\tp99=%d",
        count, zeros, table.firstKey(), table.lastKey(),
        CountTableStats.mean(table), CountTableStats.stdDev(table), table.size(),
        mode, table.get(mode),
        CountTableStats.percentile(table, 0.25), CountTableStats.percentile(table, 0.50),
        CountTableStats.percentile(table, 0.75), CountTableStats.percentile(table, 0.99));
    context.write(new Text("STATS\t" + column), new Text(out));

    // For flags (0/1), tab (0-14), date (31 days) and hourmin (24 hours): every value
    // with its count and its share of all rows.
    if (table.size() <= MAX_PRINTED_DISTINCT) {
      for (Long value : table.keySet()) {
        long n = table.get(value);
        context.write(new Text("DISTRIBUTION\t" + column + "=" + value),
            new Text(String.format("%d\t%.4f%%", n, 100.0 * n / count)));
      }
    }
  }
}
