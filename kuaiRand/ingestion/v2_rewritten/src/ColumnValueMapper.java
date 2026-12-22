import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/*
 * Job 1, stage 1 mapper: one raw CSV line in, up to 19 (column, value) pairs out.
 *
 *   input   key = byte offset of the line (not used), value = one line of a log file
 *   output  key = "column<TAB>value", value = 1
 *
 * Example. The line  0,554434,20220422,500,1650575715200,0,0,...  produces
 *   ("user_id<TAB>0", 1), ("video_id<TAB>554434", 1), ("date<TAB>20220422", 1), ...
 * After the shuffle, the reducer receives every 1 emitted for "is_click<TAB>1" and adds
 * them up, exactly as word count adds up the 1s of one word.
 */
public class ColumnValueMapper extends Mapper<LongWritable, Text, Text, LongWritable> {

  // Created once and reused for every output pair (see the course Mapper template).
  private static final LongWritable ONE = new LongWritable(1);
  private final Text outKey = new Text();

  @Override
  public void map(LongWritable key, Text value, Context context)
      throws IOException, InterruptedException {
    String line = value.toString();
    context.getCounter(ColumnProfileDriver.RowCounter.TOTAL_LINES).increment(1);

    // The header line holds column names, not data.
    if (KuaiRandSchema.isHeader(line)) {
      context.getCounter(ColumnProfileDriver.RowCounter.HEADER_LINES).increment(1);
      return;
    }

    // A row with the wrong number of fields cannot be matched to the columns: skip it.
    String[] fields = KuaiRandSchema.split(line);
    if (fields.length != KuaiRandSchema.NUM_COLUMNS) {
      context.getCounter(ColumnProfileDriver.RowCounter.MALFORMED_COLUMN_COUNT).increment(1);
      return;
    }
    context.getCounter(ColumnProfileDriver.RowCounter.DATA_ROWS).increment(1);

    /*
     * One output pair per cell. An empty cell or a cell that is not a whole number is not
     * emitted; it only increases the counter of its column, so the driver can report how
     * many missing and malformed values each column has.
     */
    for (int i = 0; i < KuaiRandSchema.NUM_COLUMNS; i++) {
      String column = KuaiRandSchema.COLUMNS[i];
      if (KuaiRandSchema.isMissing(fields[i])) {
        context.getCounter(ColumnProfileDriver.MISSING_GROUP, column).increment(1);
        continue;
      }
      Long number = KuaiRandSchema.parseInteger(fields[i]);
      if (number == null) {
        context.getCounter(ColumnProfileDriver.NON_INTEGER_GROUP, column).increment(1);
        continue;
      }
      outKey.set(column + "\t" + number);
      context.write(outKey, ONE);
    }

    /*
     * Do the date and hourmin labels agree with the exact timestamp time_ms?
     * We convert time_ms to China time and compare its day and hour with the labels.
     * If they disagree for many rows, the labels are not reliable timestamps and the
     * cleaning job must take its time from time_ms instead. (Result: they disagree for
     * 17.5% of rows, because the labels are rounded up to the next hour.)
     */
    Long timeMs = KuaiRandSchema.parseInteger(fields[KuaiRandSchema.TIME_MS]);
    Long dateLabel = KuaiRandSchema.parseInteger(fields[KuaiRandSchema.DATE]);
    Long hourLabel = KuaiRandSchema.parseInteger(fields[KuaiRandSchema.HOURMIN]);
    if (timeMs == null) {
      return;
    }
    if (timeMs < KuaiRandSchema.TS_MIN_MS || timeMs >= KuaiRandSchema.TS_MAX_MS) {
      context.getCounter(ColumnProfileDriver.RowCounter.TIME_MS_OUTSIDE_RANGE).increment(1);
    }
    if (dateLabel != null && dateLabel.longValue() != KuaiRandSchema.chinaDate(timeMs)) {
      context.getCounter(ColumnProfileDriver.RowCounter.DATE_LABEL_MISMATCH).increment(1);
    }
    // hourmin is written as hhmm, so 15:00 is 1500 = hour * 100
    if (hourLabel != null && hourLabel.longValue() != KuaiRandSchema.chinaHour(timeMs) * 100) {
      context.getCounter(ColumnProfileDriver.RowCounter.HOURMIN_LABEL_MISMATCH).increment(1);
    }
  }
}
