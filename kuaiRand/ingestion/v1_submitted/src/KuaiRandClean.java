import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job 2 - cleaning / ETL of the KuaiRand interaction logs into standardized positive events.
 *
 * Mapper: parses each CSV row and drops
 *   - header lines and rows that do not have exactly 19 fields,
 *   - rows whose required fields (user_id, video_id, date, time_ms, is_like) are missing or
 *     not integers,
 *   - rows with a negative ID, an is_like value other than 0/1, a date label outside
 *     2022-04-08..2022-05-08 or a time_ms outside the study period,
 *   - (optional, -D kuairand.drop.random=true) random-exposure rows (is_rand = 1),
 * and keeps only positive interactions (is_like = 1). All other columns are dropped.
 * It emits the event key "user_id,item_id,timestamp" (timestamp = Unix epoch seconds, taken
 * from time_ms, which is exact, rather than the rounded date/hourmin labels).
 *
 * Reducer: all copies of the same event meet at one key; it writes the key once, which removes
 * duplicate events but keeps repeat likes of the same video at different times.
 * Because the output holds only the three key fields, every copy of an event produces the same
 * output line, so it does not matter which copy is "kept".
 *
 * Every rule increments a Hadoop counter, so the report can state how many rows each rule removed.
 *
 * Output: text lines "user_id,item_id,timestamp" (no header).
 * Usage: hadoop jar kuairand.jar KuaiRandClean [-D kuairand.drop.random=true] <input> <output>
 */
public class KuaiRandClean extends Configured implements Tool {

  /** One counter per cleaning rule plus input / output totals. */
  public enum Clean {
    INPUT_LINES, HEADER_LINES, MALFORMED_COLUMN_COUNT, MISSING_REQUIRED_FIELD,
    NON_INTEGER_REQUIRED_FIELD, NEGATIVE_ID, INVALID_IS_LIKE, DATE_OUT_OF_RANGE,
    TIME_MS_OUT_OF_RANGE, RANDOM_EXPOSURE_DROPPED, NOT_POSITIVE, POSITIVE_EMITTED,
    DUPLICATE_EVENTS_REMOVED, OUTPUT_RECORDS
  }

  /** Columns that must be present and integer; the other 14 columns are not used downstream. */
  private static final int[] REQUIRED = {
      KRCommon.USER_ID, KRCommon.VIDEO_ID, KRCommon.DATE, KRCommon.TIME_MS, KRCommon.IS_LIKE
  };

  /** Validates one raw row; emits the event key only for a valid like. */
  public static class CleanMapper extends Mapper<LongWritable, Text, Text, NullWritable> {

    private boolean dropRandom;
    private final Text outKey = new Text(); // reused for every output record

    @Override
    protected void setup(Context context) {
      // optional switch from the command line; default keeps random-exposure likes
      dropRandom = context.getConfiguration().getBoolean("kuairand.drop.random", false);
    }

    @Override
    public void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String line = value.toString();
      context.getCounter(Clean.INPUT_LINES).increment(1);

      // rule 1: skip the header line of each file
      if (KRCommon.isHeader(line)) {
        context.getCounter(Clean.HEADER_LINES).increment(1);
        return;
      }
      // rule 2: a row must have exactly 19 fields
      String[] f = KRCommon.split(line);
      if (f.length != KRCommon.NUM_COLUMNS) {
        context.getCounter(Clean.MALFORMED_COLUMN_COUNT).increment(1);
        return;
      }

      // rule 3: the required fields must be present and parse as integers
      long[] v = new long[KRCommon.NUM_COLUMNS];
      for (int c : REQUIRED) {
        if (KRCommon.isMissing(f[c])) {
          context.getCounter(Clean.MISSING_REQUIRED_FIELD).increment(1);
          return;
        }
        Long parsed = KRCommon.parseLong(f[c]);
        if (parsed == null) {
          context.getCounter(Clean.NON_INTEGER_REQUIRED_FIELD).increment(1);
          return;
        }
        v[c] = parsed;
      }

      // rule 4: IDs are re-indexed from 0, so a negative ID is invalid
      if (v[KRCommon.USER_ID] < 0 || v[KRCommon.VIDEO_ID] < 0) {
        context.getCounter(Clean.NEGATIVE_ID).increment(1);
        return;
      }
      // rule 5: is_like is a 0/1 flag
      long like = v[KRCommon.IS_LIKE];
      if (like != 0 && like != 1) {
        context.getCounter(Clean.INVALID_IS_LIKE).increment(1);
        return;
      }
      // rule 6: the date label must fall inside the documented study period
      if (v[KRCommon.DATE] < KRCommon.DATE_MIN || v[KRCommon.DATE] > KRCommon.DATE_MAX) {
        context.getCounter(Clean.DATE_OUT_OF_RANGE).increment(1);
        return;
      }
      // rule 7: the exact timestamp must fall inside the study period (one day of slack before)
      long ts = v[KRCommon.TIME_MS];
      if (ts < KRCommon.TS_MIN_MS || ts >= KRCommon.TS_MAX_MS) {
        context.getCounter(Clean.TIME_MS_OUT_OF_RANGE).increment(1);
        return;
      }
      // rule 8 (optional): drop randomly exposed videos
      if (dropRandom && "1".equals(f[KRCommon.IS_RAND].trim())) {
        context.getCounter(Clean.RANDOM_EXPOSURE_DROPPED).increment(1);
        return;
      }
      // rule 9: keep only positive interactions (likes)
      if (like != 1) {
        context.getCounter(Clean.NOT_POSITIVE).increment(1);
        return;
      }

      // standardize: keep 3 of 19 columns, time in Unix seconds (same unit as the other datasets)
      outKey.set(v[KRCommon.USER_ID] + "," + v[KRCommon.VIDEO_ID] + "," + (ts / 1000L));
      context.write(outKey, NullWritable.get());
      context.getCounter(Clean.POSITIVE_EMITTED).increment(1);
    }
  }

  /** Receives all copies of one event key and writes it exactly once (deduplication). */
  public static class CleanReducer extends Reducer<Text, NullWritable, Text, NullWritable> {
    @Override
    public void reduce(Text key, Iterable<NullWritable> values, Context context)
        throws IOException, InterruptedException {
      // count how many copies of this event the mappers emitted
      long copies = 0;
      for (NullWritable ignored : values) {
        copies++;
      }
      context.write(key, NullWritable.get());                              // keep one copy
      context.getCounter(Clean.OUTPUT_RECORDS).increment(1);
      context.getCounter(Clean.DUPLICATE_EVENTS_REMOVED).increment(copies - 1); // drop the rest
    }
  }

  /** Driver: configures the job, runs it and saves the counters next to the output. */
  @Override
  public int run(String[] args) throws Exception {
    if (args.length != 2) {
      System.err.println("Usage: KuaiRandClean [-D kuairand.drop.random=true] <input path> <output path>");
      return -1;
    }
    Configuration conf = getConf();
    Path out = new Path(args[1]);
    FileSystem.get(conf).delete(out, true); // allow re-runs: remove an old output directory

    Job job = Job.getInstance(conf, "KuaiRand clean (likes, dedup)");
    job.setJarByClass(KuaiRandClean.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, out);
    job.setMapperClass(CleanMapper.class);
    // no combiner: the reducer must see every copy to count removed duplicates
    job.setReducerClass(CleanReducer.class);
    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(NullWritable.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(NullWritable.class);

    boolean ok = job.waitForCompletion(true);
    if (ok) {
      // print every counter and store them in HDFS as <output>/_counters.txt
      Counters cs = job.getCounters();
      StringBuilder sb = new StringBuilder("=== KuaiRandClean counters ===\n");
      for (Clean c : Clean.values()) {
        sb.append(c.name()).append('\t').append(cs.findCounter(c).getValue()).append('\n');
      }
      System.out.print(sb);
      KRCommon.writeText(conf, new Path(out, "_counters.txt"), sb.toString());
    }
    return ok ? 0 : 1;
  }

  /** ToolRunner parses generic options such as -D before calling run(). */
  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new KuaiRandClean(), args));
  }
}
