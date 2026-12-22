import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/*
 * Job 3: users, items, history lengths, duplicates and time range.
 * It runs once on the raw logs (before cleaning) and once on the cleaned likes (after
 * cleaning), so the two results can be compared line by line. The mapper recognises
 * both formats by the number of fields in a line (19 = raw, 3 = cleaned).
 *
 * Two chained MapReduce jobs:
 *
 *   Stage 1 (EntityCountMapper -> EntityCountCombiner -> EntityCountReducer):
 *     word count over four kinds of keys per interaction:
 *       U|user              how many interactions each user has (history length)
 *       I|item              how many interactions each video has (popularity)
 *       P|user,item         how often a user met the same video (repeated pairs)
 *       E|user,item,second  how often the exact same event occurs (duplicates)
 *     plus TIME_MIN / TIME_MAX for the first and last event.
 *     Users, items and the time range are written to the stage-1 folder; pairs and events
 *     are only counted with counters.
 *
 *   Stage 2 (HistogramMapper -> HistogramReducer):
 *     turns the per-user and per-item counts into distributions: quartiles, p90, mean,
 *     standard deviation, Gini coefficient, and how many users have at least
 *     1/3/5/10/20/50/100 interactions (the project evaluates history lengths 1, 3, 5, 10).
 *
 * Usage: hadoop jar kuairand.jar EntityProfileDriver <input> <stage-1 dir> <output dir>
 */
public class EntityProfileDriver {

  public enum EntityCounter {
    INPUT_LINES,               // every line read
    HEADER_LINES,              // header lines (raw logs only)
    BAD_LINES,                 // lines that are neither a raw row nor a cleaned record
    INTERACTIONS,              // valid interaction lines
    USERS,                     // distinct users
    ITEMS,                     // distinct videos
    DISTINCT_USER_ITEM_PAIRS,  // distinct (user, video) pairs
    REPEATED_USER_ITEM_PAIRS,  // pairs that occur more than once
    DISTINCT_EVENTS,           // distinct (user, video, second) events
    DUPLICATE_EVENTS           // extra copies of an event
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 3) {
      System.err.println("Usage: EntityProfileDriver <input path> <stage-1 output path> <output path>");
      System.exit(-1);
    }
    Path input = new Path(args[0]);
    Path counts = new Path(args[1]);
    Path output = new Path(args[2]);
    Configuration conf = new Configuration();

    // ---- Stage 1: count per user, item, pair and event; find the time range.
    Job countJob = Job.getInstance(conf, "KuaiRand Job 3, stage 1: count per entity");
    countJob.setJarByClass(EntityProfileDriver.class);
    FileInputFormat.addInputPath(countJob, input);
    FileOutputFormat.setOutputPath(countJob, counts);
    countJob.setMapperClass(EntityCountMapper.class);
    countJob.setCombinerClass(EntityCountCombiner.class);
    countJob.setReducerClass(EntityCountReducer.class);
    countJob.setOutputKeyClass(Text.class);
    countJob.setOutputValueClass(LongWritable.class);
    if (!countJob.waitForCompletion(true)) {
      System.exit(1);
    }

    // ---- Stage 2: distributions of the counts. Only four keys, so one reducer.
    Job histogramJob = Job.getInstance(conf, "KuaiRand Job 3, stage 2: distributions");
    histogramJob.setJarByClass(EntityProfileDriver.class);
    FileInputFormat.addInputPath(histogramJob, counts);
    FileOutputFormat.setOutputPath(histogramJob, output);
    histogramJob.setMapperClass(HistogramMapper.class);
    histogramJob.setReducerClass(HistogramReducer.class);
    histogramJob.setNumReduceTasks(1);
    // The mapper emits (Text, LongWritable) but the reducer writes (Text, Text). When the
    // two differ, the map output types must be set separately; otherwise Hadoop assumes
    // the map output has the final output types and the job fails with a type mismatch.
    histogramJob.setMapOutputKeyClass(Text.class);
    histogramJob.setMapOutputValueClass(LongWritable.class);
    histogramJob.setOutputKeyClass(Text.class);
    histogramJob.setOutputValueClass(Text.class);
    if (!histogramJob.waitForCompletion(true)) {
      System.exit(1);
    }

    // ---- Print the stage-1 counters and the density on standard output.
    Counters counters = countJob.getCounters();
    System.out.println("=== Job 3 counters: " + input + " ===");
    for (EntityCounter c : EntityCounter.values()) {
      System.out.println(c.name() + "\t" + counters.findCounter(c).getValue());
    }
    /*
     * Density = observed interactions / all possible (user, video) pairs. With 971 users
     * and 158,056 videos there are 153 million possible pairs, of which 182,382 are liked:
     * a density of about 0.12%. Low density is what makes collaborative filtering hard.
     */
    double users = counters.findCounter(EntityCounter.USERS).getValue();
    double items = counters.findCounter(EntityCounter.ITEMS).getValue();
    double interactions = counters.findCounter(EntityCounter.INTERACTIONS).getValue();
    double pairs = counters.findCounter(EntityCounter.DISTINCT_USER_ITEM_PAIRS).getValue();
    System.out.println(String.format("DENSITY\t%.6e (interactions / (users * items))",
        interactions / (users * items)));
    System.out.println(String.format("DENSITY_DISTINCT_PAIRS\t%.6e (distinct pairs / (users * items))",
        pairs / (users * items)));
    System.exit(0);
  }
}
