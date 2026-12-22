import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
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
 * Job 3 - user / item / event profiling, run on the raw logs (before cleaning) and on the
 * cleaned positives (after cleaning). Two chained MapReduce jobs:
 *
 * Stage 1 (EntityMapper -> SumCombiner -> EntityReducer) counts, per user, per item, per
 * (user,item) pair and per exact event (user,item,timestamp), plus the overall time range.
 *   output lines: "U \t user_id \t n", "I \t item_id \t n", "T \t min_ts \t max_ts"
 *   counters:     users, items, distinct pairs, repeated pairs, duplicate events
 *
 * Stage 2 (HistogramMapper -> HistogramReducer) turns the per-user and per-item counts into
 * distributions: min, quartiles, median, p90, max, mean, std, Gini coefficient, and how many
 * users have at least 1/3/5/10/20 interactions (the history lengths used in the experiments).
 *
 * The input format is detected per line: 19-column raw CSV or 3-column cleaned
 * "user_id,item_id,timestamp_seconds".
 *
 * Usage: hadoop jar kuairand.jar KuaiRandEntityProfile <input> <work dir> <output dir>
 */
public class KuaiRandEntityProfile extends Configured implements Tool {

  /** Counters of stage 1; the number of distinct keys of each type is counted in the reducer. */
  public enum Entity {
    INPUT_LINES, HEADER_LINES, BAD_LINES, INTERACTIONS,
    USERS, ITEMS, DISTINCT_USER_ITEM_PAIRS, REPEATED_USER_ITEM_PAIRS,
    DISTINCT_EVENTS, DUPLICATE_EVENTS
  }

  // ---------------------------------------------------------------- stage 1

  /**
   * Emits four counting keys per interaction:
   *   U|user, I|item, P|user,item (pair) and E|user,item,second (exact event), each with value 1.
   * It also tracks the smallest and largest timestamp of its split.
   */
  public static class EntityMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
    private static final LongWritable ONE = new LongWritable(1);
    private final Text k = new Text(); // reused output key
    private long minTs = Long.MAX_VALUE;
    private long maxTs = Long.MIN_VALUE;

    @Override
    public void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String line = value.toString();
      context.getCounter(Entity.INPUT_LINES).increment(1);
      if (KRCommon.isHeader(line)) {
        context.getCounter(Entity.HEADER_LINES).increment(1);
        return;
      }
      // detect the format by the number of fields
      String[] f = KRCommon.split(line);
      Long user;
      Long item;
      Long ts; // epoch seconds
      if (f.length == KRCommon.NUM_COLUMNS) {
        // raw log row: take the exact time_ms and convert it to seconds
        user = KRCommon.parseLong(f[KRCommon.USER_ID]);
        item = KRCommon.parseLong(f[KRCommon.VIDEO_ID]);
        Long ms = KRCommon.parseLong(f[KRCommon.TIME_MS]);
        ts = ms == null ? null : ms / 1000L;
      } else if (f.length == 3) {
        // cleaned row: user_id,item_id,timestamp (already in seconds)
        user = KRCommon.parseLong(f[0]);
        item = KRCommon.parseLong(f[1]);
        ts = KRCommon.parseLong(f[2]);
      } else {
        context.getCounter(Entity.BAD_LINES).increment(1);
        return;
      }
      if (user == null || item == null || ts == null) {
        context.getCounter(Entity.BAD_LINES).increment(1);
        return;
      }
      context.getCounter(Entity.INTERACTIONS).increment(1);
      minTs = Math.min(minTs, ts);
      maxTs = Math.max(maxTs, ts);

      emit(context, "U|" + user);                              // interactions per user
      emit(context, "I|" + item);                              // interactions per item
      emit(context, "P|" + user + "," + item);                 // per (user, item) pair
      emit(context, "E|" + user + "," + item + "," + ts);      // per exact event
    }

    private void emit(Context context, String key) throws IOException, InterruptedException {
      k.set(key);
      context.write(k, ONE);
    }

    /** Emits the time range of this split once. */
    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
      if (minTs <= maxTs) {
        context.write(new Text("T|min"), new LongWritable(minTs));
        context.write(new Text("T|max"), new LongWritable(maxTs));
      }
    }
  }

  /** Sums counts; for the time-range keys keeps the min / max instead. */
  public static class SumCombiner extends Reducer<Text, LongWritable, Text, LongWritable> {
    @Override
    public void reduce(Text key, Iterable<LongWritable> values, Context context)
        throws IOException, InterruptedException {
      context.write(key, new LongWritable(combine(key.toString(), values)));
    }
  }

  /**
   * Shared by the combiner and the reducer: min for "T|min", max for "T|max", sum otherwise.
   * All three operations are associative, so applying the combiner does not change the result.
   */
  static long combine(String key, Iterable<LongWritable> values) {
    if (key.equals("T|min")) {
      long m = Long.MAX_VALUE;
      for (LongWritable v : values) {
        m = Math.min(m, v.get());
      }
      return m;
    }
    if (key.equals("T|max")) {
      long m = Long.MIN_VALUE;
      for (LongWritable v : values) {
        m = Math.max(m, v.get());
      }
      return m;
    }
    long s = 0;
    for (LongWritable v : values) {
      s += v.get();
    }
    return s;
  }

  /**
   * One reduce call per distinct key. Users and items are written out with their counts
   * (input of stage 2); pairs and events are only counted through Hadoop counters.
   */
  public static class EntityReducer extends Reducer<Text, LongWritable, Text, Text> {
    @Override
    public void reduce(Text key, Iterable<LongWritable> values, Context context)
        throws IOException, InterruptedException {
      String k = key.toString();
      long n = combine(k, values);
      char type = k.charAt(0);
      String id = k.substring(2);
      switch (type) {
        case 'U': // one distinct user with n interactions
          context.getCounter(Entity.USERS).increment(1);
          context.write(new Text("U"), new Text(id + "\t" + n));
          break;
        case 'I': // one distinct item with n interactions
          context.getCounter(Entity.ITEMS).increment(1);
          context.write(new Text("I"), new Text(id + "\t" + n));
          break;
        case 'P': // one distinct (user, item) pair; n > 1 means the user met the item again
          context.getCounter(Entity.DISTINCT_USER_ITEM_PAIRS).increment(1);
          if (n > 1) {
            context.getCounter(Entity.REPEATED_USER_ITEM_PAIRS).increment(1);
          }
          break;
        case 'E': // one distinct event; the n - 1 extra copies are duplicates
          context.getCounter(Entity.DISTINCT_EVENTS).increment(1);
          context.getCounter(Entity.DUPLICATE_EVENTS).increment(n - 1);
          break;
        case 'T': // overall min or max timestamp
          context.write(new Text("T"), new Text(id + "\t" + n));
          break;
        default:
          break;
      }
    }
  }

  // ---------------------------------------------------------------- stage 2

  /**
   * Reads the stage-1 lines and builds two histograms in memory:
   * history length -> number of users, and popularity -> number of items.
   */
  public static class HistogramMapper extends Mapper<LongWritable, Text, Text, Text> {
    private final Map<Long, Long> userHist = new HashMap<Long, Long>();
    private final Map<Long, Long> itemHist = new HashMap<Long, Long>();

    @Override
    public void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String[] p = value.toString().split("\t");
      if (p.length != 3) {
        return;
      }
      if (p[0].equals("T")) {
        // pass the time range through to the reducer
        context.write(new Text("time_range"), new Text(p[1] + "," + p[2]));
        return;
      }
      long n = Long.parseLong(p[2]);
      Map<Long, Long> h = p[0].equals("U") ? userHist : itemHist;
      Long c = h.get(n);
      h.put(n, c == null ? 1L : c + 1L);
    }

    /** Emits the partial histograms once per mapper. */
    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
      for (Map.Entry<Long, Long> e : userHist.entrySet()) {
        context.write(new Text("user_history_length"), new Text(e.getKey() + "," + e.getValue()));
      }
      for (Map.Entry<Long, Long> e : itemHist.entrySet()) {
        context.write(new Text("item_popularity"), new Text(e.getKey() + "," + e.getValue()));
      }
    }
  }

  /** Merges the histograms and computes the distribution statistics from them. */
  public static class HistogramReducer extends Reducer<Text, Text, Text, Text> {
    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {
      String k = key.toString();
      if (k.equals("time_range")) {
        // first and last event, in epoch seconds and in readable China time
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (Text t : values) {
          String[] p = t.toString().split(",");
          if (p[0].equals("min")) {
            min = Math.min(min, Long.parseLong(p[1]));
          } else {
            max = Math.max(max, Long.parseLong(p[1]));
          }
        }
        context.write(key, new Text("min=" + min + " [" + KRCommon.readable(min * 1000L) + "]"
            + "\tmax=" + max + " [" + KRCommon.readable(max * 1000L) + "]"));
        return;
      }

      // value -> number of users (or items) having that many interactions
      TreeMap<Long, Long> hist = new TreeMap<Long, Long>();
      for (Text t : values) {
        String[] p = t.toString().split(",");
        long v = Long.parseLong(p[0]);
        long c = Long.parseLong(p[1]);
        Long old = hist.get(v);
        hist.put(v, old == null ? c : old + c);
      }
      // n entities, their total interactions, mean and sample standard deviation
      long n = 0;
      double sum = 0;
      double sumSq = 0;
      for (Map.Entry<Long, Long> e : hist.entrySet()) {
        n += e.getValue();
        sum += (double) e.getKey() * e.getValue();
        sumSq += (double) e.getKey() * e.getKey() * e.getValue();
      }
      double mean = sum / n;
      double std = n > 1 ? Math.sqrt(Math.max(0, (sumSq - n * mean * mean) / (n - 1))) : 0;

      // Gini over the ascending-sorted counts x_1..x_n: G = 2*sum(i*x_i)/(n*sum x) - (n+1)/n
      double weighted = 0;
      long rank = 0;
      for (Map.Entry<Long, Long> e : hist.entrySet()) {
        long c = e.getValue();
        // ranks rank+1 .. rank+c all hold value x: sum of those ranks = c*rank + c*(c+1)/2
        weighted += (double) e.getKey() * (c * (double) rank + c * (c + 1.0) / 2.0);
        rank += c;
      }
      double gini = 2.0 * weighted / (n * sum) - (n + 1.0) / n;

      context.write(key, new Text(String.format(
          "n=%d\ttotal=%.0f\tmin=%d\tp25=%d\tmedian=%d\tp75=%d\tp90=%d\tmax=%d\tmean=%.3f\tstddev=%.3f\tgini=%.4f",
          n, sum, hist.firstKey(), pct(hist, n, 0.25), pct(hist, n, 0.5), pct(hist, n, 0.75),
          pct(hist, n, 0.9), hist.lastKey(), mean, std, gini)));

      // how many users (items) have at least th interactions; 1/3/5/10 are the history lengths h
      long[] thresholds = {1, 3, 5, 10, 20, 50, 100};
      for (long th : thresholds) {
        long atLeast = 0;
        for (Map.Entry<Long, Long> e : hist.tailMap(th, true).entrySet()) {
          atLeast += e.getValue();
        }
        context.write(new Text(k + "_at_least_" + th),
            new Text(String.format("%d\t%.2f%%", atLeast, 100.0 * atLeast / n)));
      }
    }

    /** Same nearest-rank percentile as Job 1. */
    private static long pct(TreeMap<Long, Long> hist, long n, double q) {
      return KuaiRandProfile.ProfileReducer.percentile(hist, n, q);
    }
  }

  // ---------------------------------------------------------------- driver

  /** Runs stage 1 into the work directory, then stage 2 into the output directory. */
  @Override
  public int run(String[] args) throws Exception {
    if (args.length != 3) {
      System.err.println("Usage: KuaiRandEntityProfile <input path> <work path> <output path>");
      return -1;
    }
    Configuration conf = getConf();
    Path in = new Path(args[0]);
    Path work = new Path(args[1]);
    Path out = new Path(args[2]);
    FileSystem fs = FileSystem.get(conf);
    fs.delete(work, true); // allow re-runs
    fs.delete(out, true);

    // stage 1: counts per user / item / pair / event (combiner shrinks the shuffle)
    Job j1 = Job.getInstance(conf, "KuaiRand entity profile 1/2: " + in.getName());
    j1.setJarByClass(KuaiRandEntityProfile.class);
    FileInputFormat.addInputPath(j1, in);
    FileOutputFormat.setOutputPath(j1, work);
    j1.setMapperClass(EntityMapper.class);
    j1.setCombinerClass(SumCombiner.class);
    j1.setReducerClass(EntityReducer.class);
    j1.setMapOutputKeyClass(Text.class);
    j1.setMapOutputValueClass(LongWritable.class);
    j1.setOutputKeyClass(Text.class);
    j1.setOutputValueClass(Text.class);
    if (!j1.waitForCompletion(true)) {
      return 1;
    }

    // stage 2: distributions of the counts (one reducer, a handful of keys)
    Job j2 = Job.getInstance(conf, "KuaiRand entity profile 2/2: " + in.getName());
    j2.setJarByClass(KuaiRandEntityProfile.class);
    FileInputFormat.addInputPath(j2, work);
    FileOutputFormat.setOutputPath(j2, out);
    j2.setMapperClass(HistogramMapper.class);
    j2.setReducerClass(HistogramReducer.class);
    j2.setNumReduceTasks(1);
    j2.setMapOutputKeyClass(Text.class);
    j2.setMapOutputValueClass(Text.class);
    j2.setOutputKeyClass(Text.class);
    j2.setOutputValueClass(Text.class);
    if (!j2.waitForCompletion(true)) {
      return 1;
    }

    // summary from the stage-1 counters: totals, duplicates and density
    Counters cs = j1.getCounters();
    long users = cs.findCounter(Entity.USERS).getValue();
    long items = cs.findCounter(Entity.ITEMS).getValue();
    long inter = cs.findCounter(Entity.INTERACTIONS).getValue();
    StringBuilder sb = new StringBuilder("=== KuaiRandEntityProfile: " + in + " ===\n");
    for (Entity e : Entity.values()) {
      sb.append(e.name()).append('\t').append(cs.findCounter(e).getValue()).append('\n');
    }
    // density = observed interactions / all possible user-item pairs
    sb.append(String.format("DENSITY\t%.6e (interactions / (users * items))%n",
        (double) inter / ((double) users * items)));
    sb.append(String.format("DENSITY_DISTINCT_PAIRS\t%.6e%n",
        (double) cs.findCounter(Entity.DISTINCT_USER_ITEM_PAIRS).getValue() / ((double) users * items)));
    System.out.print(sb);
    KRCommon.writeText(conf, new Path(out, "_summary.txt"), sb.toString());
    return 0;
  }

  /** ToolRunner parses generic options such as -D before calling run(). */
  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new KuaiRandEntityProfile(), args));
  }
}
