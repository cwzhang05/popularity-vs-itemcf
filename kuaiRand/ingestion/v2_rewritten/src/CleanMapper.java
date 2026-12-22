import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/*
 * Job 2 mapper: checks one raw row against the cleaning rules and keeps it only if it is a
 * valid like.
 *
 *   input   key = byte offset (not used), value = one line of a log file
 *   output  key = "user_id,item_id,timestamp" (timestamp in Unix seconds), value = nothing
 *
 * The rules are checked in order. The first rule a row breaks increases that rule's
 * counter, and "return" ends the map call without output (the row is dropped).
 * The value is NullWritable because the key already holds everything we keep.
 */
public class CleanMapper extends Mapper<LongWritable, Text, Text, NullWritable> {

  // The five columns the rules read; the other 14 columns are not used later.
  private static final int[] REQUIRED = {
      KuaiRandSchema.USER_ID, KuaiRandSchema.VIDEO_ID, KuaiRandSchema.DATE,
      KuaiRandSchema.TIME_MS, KuaiRandSchema.IS_LIKE
  };

  private final Text outKey = new Text();

  @Override
  public void map(LongWritable key, Text value, Context context)
      throws IOException, InterruptedException {
    String line = value.toString();
    context.getCounter(CleanDriver.CleanCounter.INPUT_LINES).increment(1);

    // Rule 1: skip the header line of each file.
    if (KuaiRandSchema.isHeader(line)) {
      context.getCounter(CleanDriver.CleanCounter.HEADER_LINES).increment(1);
      return;
    }

    // Rule 2: a row must have exactly 19 fields.
    String[] fields = KuaiRandSchema.split(line);
    if (fields.length != KuaiRandSchema.NUM_COLUMNS) {
      context.getCounter(CleanDriver.CleanCounter.MALFORMED_COLUMN_COUNT).increment(1);
      return;
    }

    // Rule 3: the five required fields must be present and be whole numbers.
    // They are read into the array number[], at the same positions as in fields[].
    long[] number = new long[KuaiRandSchema.NUM_COLUMNS];
    for (int c : REQUIRED) {
      if (KuaiRandSchema.isMissing(fields[c])) {
        context.getCounter(CleanDriver.CleanCounter.MISSING_REQUIRED_FIELD).increment(1);
        return;
      }
      Long parsed = KuaiRandSchema.parseInteger(fields[c]);
      if (parsed == null) {
        context.getCounter(CleanDriver.CleanCounter.NON_INTEGER_REQUIRED_FIELD).increment(1);
        return;
      }
      number[c] = parsed;
    }
    long user = number[KuaiRandSchema.USER_ID];
    long video = number[KuaiRandSchema.VIDEO_ID];
    long date = number[KuaiRandSchema.DATE];
    long timeMs = number[KuaiRandSchema.TIME_MS];
    long like = number[KuaiRandSchema.IS_LIKE];

    // Rule 4: the IDs are numbered from 0, so a negative ID is invalid.
    if (user < 0 || video < 0) {
      context.getCounter(CleanDriver.CleanCounter.NEGATIVE_ID).increment(1);
      return;
    }

    // Rule 5: is_like is a yes/no flag, so only 0 and 1 are valid.
    if (like != 0 && like != 1) {
      context.getCounter(CleanDriver.CleanCounter.INVALID_IS_LIKE).increment(1);
      return;
    }

    // Rule 6: the date label must lie in the documented study period.
    if (date < KuaiRandSchema.DATE_MIN || date > KuaiRandSchema.DATE_MAX) {
      context.getCounter(CleanDriver.CleanCounter.DATE_OUT_OF_RANGE).increment(1);
      return;
    }

    // Rule 7: the exact time must lie in the study period (starting one day early,
    // see KuaiRandSchema.TS_MIN_MS for the reason).
    if (timeMs < KuaiRandSchema.TS_MIN_MS || timeMs >= KuaiRandSchema.TS_MAX_MS) {
      context.getCounter(CleanDriver.CleanCounter.TIME_MS_OUT_OF_RANGE).increment(1);
      return;
    }

    // Rule 8: keep only positive interactions, i.e. likes.
    if (like != 1) {
      context.getCounter(CleanDriver.CleanCounter.NOT_POSITIVE).increment(1);
      return;
    }

    /*
     * Standardize the record:
     *  - keep 3 of the 19 columns, and call video_id "item_id" as in the other datasets;
     *  - take the time from time_ms (exact) rather than from the rounded date/hourmin
     *    labels, and divide by 1000 to get Unix seconds, the unit of the other datasets.
     * The whole record is the key, so identical events meet in one reduce call.
     */
    long seconds = timeMs / 1000;
    outKey.set(user + "," + video + "," + seconds);
    context.write(outKey, NullWritable.get());
    context.getCounter(CleanDriver.CleanCounter.POSITIVE_EMITTED).increment(1);
  }
}
