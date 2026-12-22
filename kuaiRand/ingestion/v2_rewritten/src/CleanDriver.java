import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/*
 * Job 2: clean the raw logs into the positive interactions the project uses.
 *
 * It combines two filtering patterns from Lecture 5:
 *   - Filtering (CleanMapper): each row is checked against the rules; invalid rows and
 *     rows that are not likes are dropped. Only 3 of the 19 columns are kept.
 *   - Distinct (CleanReducer): the mapper emits the event "user_id,item_id,timestamp" as
 *     the key; the shuffle brings all copies of one event to one reduce call, which
 *     writes it once. This removes duplicate events.
 *
 * Output: text lines "user_id,item_id,timestamp" (timestamp in Unix seconds), no header.
 *
 * Usage: hadoop jar kuairand.jar CleanDriver <input dir> <output dir>
 */
public class CleanDriver {

  // One counter per cleaning rule, so the report can say how many rows each rule removed.
  public enum CleanCounter {
    INPUT_LINES,                 // every line read
    HEADER_LINES,                // rule 1: header lines
    MALFORMED_COLUMN_COUNT,      // rule 2: not exactly 19 fields
    MISSING_REQUIRED_FIELD,      // rule 3: a required field is empty
    NON_INTEGER_REQUIRED_FIELD,  // rule 3: a required field is not a whole number
    NEGATIVE_ID,                 // rule 4: user_id or video_id below 0
    INVALID_IS_LIKE,             // rule 5: is_like is not 0 or 1
    DATE_OUT_OF_RANGE,           // rule 6: date label outside 2022-04-08 .. 2022-05-08
    TIME_MS_OUT_OF_RANGE,        // rule 7: time_ms outside the study period
    NOT_POSITIVE,                // rule 8: valid row, but not a like
    POSITIVE_EMITTED,            // likes sent to the reducer
    DUPLICATE_EVENTS_REMOVED,    // reducer: extra copies of an event
    OUTPUT_RECORDS               // reducer: clean records written
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 2) {
      System.err.println("Usage: CleanDriver <input path> <output path>");
      System.exit(-1);
    }
    Configuration conf = new Configuration();
    Job job = Job.getInstance(conf, "KuaiRand Job 2: clean (valid likes, deduplicated)");
    job.setJarByClass(CleanDriver.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    job.setMapperClass(CleanMapper.class);
    job.setReducerClass(CleanReducer.class);

    /*
     * No combiner, on purpose. The Distinct pattern could use the reducer as a combiner,
     * but then two copies of an event in the same map task would be merged before the
     * reducer sees them, and the reducer could no longer count how many copies it removed.
     */

    // One reducer writes one output file, sorted by the key. This makes the output easy
    // to inspect and to load later; the cleaned data (3.9 MB) is small enough for one task.
    job.setNumReduceTasks(1);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(NullWritable.class);

    boolean ok = job.waitForCompletion(true);
    if (ok) {
      // Print every counter on standard output (saved by the shell script, see Job 1).
      Counters counters = job.getCounters();
      System.out.println("=== Job 2 counters ===");
      for (CleanCounter c : CleanCounter.values()) {
        System.out.println(c.name() + "\t" + counters.findCounter(c).getValue());
      }
    }
    System.exit(ok ? 0 : 1);
  }
}
