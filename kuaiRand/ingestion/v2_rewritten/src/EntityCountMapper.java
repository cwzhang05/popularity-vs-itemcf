import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/*
 * Job 3, stage 1 mapper: six output pairs per interaction.
 *
 *   input   a raw log row (19 fields) or a cleaned record "user_id,item_id,timestamp"
 *   output  ("U|user", 1)  ("I|item", 1)  ("P|user,item", 1)  ("E|user,item,second", 1)
 *           ("TIME_MIN", second)  ("TIME_MAX", second)
 *
 * Example: the cleaned record 0,1122064,1651400621 gives
 *   ("U|0", 1), ("I|1122064", 1), ("P|0,1122064", 1), ("E|0,1122064,1651400621", 1),
 *   ("TIME_MIN", 1651400621), ("TIME_MAX", 1651400621).
 * The letter before "|" tells the reducer what kind of count the key is.
 */
public class EntityCountMapper extends Mapper<LongWritable, Text, Text, LongWritable> {

  private static final LongWritable ONE = new LongWritable(1);
  private final Text outKey = new Text();
  private final LongWritable outTime = new LongWritable();

  @Override
  public void map(LongWritable key, Text value, Context context)
      throws IOException, InterruptedException {
    String line = value.toString();
    context.getCounter(EntityProfileDriver.EntityCounter.INPUT_LINES).increment(1);
    if (KuaiRandSchema.isHeader(line)) {
      context.getCounter(EntityProfileDriver.EntityCounter.HEADER_LINES).increment(1);
      return;
    }

    // Recognise the format by the number of fields, and read user, item and time.
    String[] fields = KuaiRandSchema.split(line);
    Long user;
    Long item;
    Long seconds;
    if (fields.length == KuaiRandSchema.NUM_COLUMNS) {
      // raw row: the time is time_ms in milliseconds; use seconds, as the cleaning job does
      user = KuaiRandSchema.parseInteger(fields[KuaiRandSchema.USER_ID]);
      item = KuaiRandSchema.parseInteger(fields[KuaiRandSchema.VIDEO_ID]);
      Long timeMs = KuaiRandSchema.parseInteger(fields[KuaiRandSchema.TIME_MS]);
      seconds = (timeMs == null) ? null : timeMs / 1000;
    } else if (fields.length == 3) {
      // cleaned record: user_id, item_id, timestamp (already in seconds)
      user = KuaiRandSchema.parseInteger(fields[0]);
      item = KuaiRandSchema.parseInteger(fields[1]);
      seconds = KuaiRandSchema.parseInteger(fields[2]);
    } else {
      context.getCounter(EntityProfileDriver.EntityCounter.BAD_LINES).increment(1);
      return;
    }
    if (user == null || item == null || seconds == null) {
      context.getCounter(EntityProfileDriver.EntityCounter.BAD_LINES).increment(1);
      return;
    }
    context.getCounter(EntityProfileDriver.EntityCounter.INTERACTIONS).increment(1);

    // Four counting keys, each with the value 1 (word count).
    emit(context, "U|" + user);
    emit(context, "I|" + item);
    emit(context, "P|" + user + "," + item);
    emit(context, "E|" + user + "," + item + "," + seconds);

    // The time itself, twice: the combiner and reducer keep the smallest value of
    // TIME_MIN and the largest value of TIME_MAX (like the min / max of MinMaxCount).
    outTime.set(seconds);
    outKey.set("TIME_MIN");
    context.write(outKey, outTime);
    outKey.set("TIME_MAX");
    context.write(outKey, outTime);
  }

  private void emit(Context context, String countingKey) throws IOException, InterruptedException {
    outKey.set(countingKey);
    context.write(outKey, ONE);
  }
}
