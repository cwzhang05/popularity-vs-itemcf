import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/*
 * Job 1: profile every column of the raw interaction logs.
 *
 * Question: for each of the 19 columns, are values missing or malformed, which values
 * occur, and what are the count, minimum, maximum, mean, standard deviation, median and
 * quartiles?
 *
 * The job runs two MapReduce jobs one after the other (job chaining):
 *
 *   Stage 1 (ColumnValueMapper -> SumReducer): count how often each value of each column
 *     occurs. This is word count, with the pair (column, value) in the role of the word:
 *     the cell is_click=1 is counted like the word "hello". Output lines look like
 *         is_click <TAB> 1 <TAB> 4437332
 *     The same mapper also counts missing values, malformed rows and rows whose date and
 *     hour labels disagree with time_ms, using Hadoop counters.
 *
 *   Stage 2 (ColumnSummaryMapper -> ColumnSummaryReducer): read the stage-1 lines, bring all
 *     values of one column to one reduce call, and compute the statistics from them
 *     (Method 2 of the median / standard deviation example: a sorted count table).
 *
 * Why two stages? A median needs all values of a column in one place. Sending 11.8 million
 * raw values per column to one reducer would be slow; stage 1 first shrinks them to one
 * line per distinct value (for is_click, two lines instead of 11.8 million).
 *
 * Usage: hadoop jar kuairand.jar ColumnProfileDriver <input dir> <stage-1 dir> <output dir>
 */
public class ColumnProfileDriver {

  /*
   * Hadoop counters of stage 1 (Lecture 5, "Counters"). A counter is a named number that
   * every map task can increase. Hadoop adds up the counts of all tasks and reports the
   * totals when the job ends, so counting needs no reducer at all.
   */
  public enum RowCounter {
    TOTAL_LINES,             // every line read, header lines included
    HEADER_LINES,            // the first line of each file
    MALFORMED_COLUMN_COUNT,  // rows that do not have exactly 19 fields
    DATA_ROWS,               // rows with 19 fields
    DATE_LABEL_MISMATCH,     // the date label differs from the China-time date of time_ms
    HOURMIN_LABEL_MISMATCH,  // the hour label differs from the China-time hour of time_ms
    TIME_MS_OUTSIDE_RANGE    // time_ms outside the study period
  }

  /*
   * Missing and non-integer cells are counted per column. Their counter names are the
   * column names, which are only known while the program runs, so these are "dynamic
   * counters" (group name + counter name), like context.getCounter("TemperatureQuality",
   * quality) in the lecture.
   */
  public static final String MISSING_GROUP = "Missing values per column";
  public static final String NON_INTEGER_GROUP = "Non-integer values per column";

  public static void main(String[] args) throws Exception {
    if (args.length != 3) {
      System.err.println("Usage: ColumnProfileDriver <input path> <stage-1 output path> <output path>");
      System.exit(-1);
    }
    Path input = new Path(args[0]);
    Path counts = new Path(args[1]);
    Path output = new Path(args[2]);
    Configuration conf = new Configuration();

    // ---- Stage 1: count each (column, value) pair.
    // The combiner is the reducer itself: adding counts is associative and commutative,
    // so partial sums on the map side give the same final sums with much less shuffle.
    Job countJob = Job.getInstance(conf, "KuaiRand Job 1, stage 1: count column values");
    countJob.setJarByClass(ColumnProfileDriver.class);
    FileInputFormat.addInputPath(countJob, input);
    FileOutputFormat.setOutputPath(countJob, counts);
    countJob.setMapperClass(ColumnValueMapper.class);
    countJob.setCombinerClass(SumReducer.class);
    countJob.setReducerClass(SumReducer.class);
    countJob.setOutputKeyClass(Text.class);
    countJob.setOutputValueClass(LongWritable.class);
    if (!countJob.waitForCompletion(true)) {
      System.exit(1);
    }

    // ---- Stage 2: one reduce call per column turns its value counts into statistics.
    // Its input is the output folder of stage 1. One reducer writes one sorted result file.
    Job summaryJob = Job.getInstance(conf, "KuaiRand Job 1, stage 2: column statistics");
    summaryJob.setJarByClass(ColumnProfileDriver.class);
    FileInputFormat.addInputPath(summaryJob, counts);
    FileOutputFormat.setOutputPath(summaryJob, output);
    summaryJob.setMapperClass(ColumnSummaryMapper.class);
    summaryJob.setReducerClass(ColumnSummaryReducer.class);
    summaryJob.setNumReduceTasks(1);
    summaryJob.setOutputKeyClass(Text.class);
    summaryJob.setOutputValueClass(Text.class);
    if (!summaryJob.waitForCompletion(true)) {
      System.exit(1);
    }

    // ---- Print the stage-1 counters as a small table on standard output.
    // Hadoop's own progress messages go to standard error, so the shell script can save
    // just this table with  hadoop jar ... | tee results/job1_counters.txt
    Counters counters = countJob.getCounters();
    System.out.println("=== Job 1 counters ===");
    for (RowCounter c : RowCounter.values()) {
      System.out.println(c.name() + "\t" + counters.findCounter(c).getValue());
    }
    for (String column : KuaiRandSchema.COLUMNS) {
      long missing = counters.findCounter(MISSING_GROUP, column).getValue();
      long nonInteger = counters.findCounter(NON_INTEGER_GROUP, column).getValue();
      System.out.println("MISSING_OR_NON_INTEGER\t" + column + "\tmissing=" + missing
          + "\tnon_integer=" + nonInteger);
    }
    System.exit(0);
  }
}
