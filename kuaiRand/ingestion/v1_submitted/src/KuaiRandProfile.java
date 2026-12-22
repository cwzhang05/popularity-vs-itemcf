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
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job 1 - column profiling of the raw KuaiRand interaction logs.
 *
 * For every one of the 19 columns: non-missing count, missing, non-integer, zeros, min, max,
 * mean and standard deviation. For the non-ID columns it also gathers the full value frequency,
 * from which the reducer derives distinct count, mode, quartiles and median, and prints the
 * complete distribution of low-cardinality columns (flags, tab, date, hourmin).
 * It also counts rows per source file, malformed rows, and rows whose date/hourmin label
 * disagrees with time_ms.
 *
 * The mapper uses in-mapper combining: it aggregates its whole split in memory and emits once
 * in cleanup(), so the shuffle carries a few thousand records instead of one per cell.
 *
 * Map output keys (one reducer receives all of them):
 *   "S|NN|column"  -> encoded Moments of one column from one mapper
 *   "F|NN|column"  -> "value,count" pairs of one column from one mapper
 *   "R|source"     -> number of data rows one mapper read from that source file
 * NN is the column index, so the report lists the columns in file order.
 *
 * Usage: hadoop jar kuairand.jar KuaiRandProfile <input dir> <output dir>
 */
public class KuaiRandProfile extends Configured implements Tool {

  /** Row-level counters: structure checks and the date/hourmin label checks. */
  public enum Rows {
    TOTAL_LINES, HEADER_LINES, MALFORMED_COLUMN_COUNT, DATA_ROWS,
    DATE_LABEL_MISMATCH, HOURMIN_LABEL_MISMATCH, TIME_MS_OUTSIDE_RANGE
  }

  /** Running statistics for one column, mergeable across splits (Chan et al. parallel variance). */
  static final class Moments {
    long n;          // number of valid integer values
    long missing;    // empty or "null"/"NaN" cells
    long invalid;    // cells that are present but not integers
    long zeros;      // values equal to 0 (a possible missing-value marker)
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    double mean;     // running mean
    double m2;       // running sum of squared deviations from the mean

    /** Adds one value (Welford's online update, numerically stable for 11.8M values). */
    void add(long x) {
      n++;
      if (x == 0) {
        zeros++;
      }
      if (x < min) {
        min = x;
      }
      if (x > max) {
        max = x;
      }
      double delta = x - mean;
      mean += delta / n;
      m2 += delta * (x - mean);
    }

    /** Merges the statistics of another split into this one (Chan's pairwise formula). */
    void merge(Moments o) {
      if (o.n > 0) {
        long total = n + o.n;
        double delta = o.mean - mean;
        mean = mean + delta * o.n / total;
        m2 = m2 + o.m2 + delta * delta * ((double) n * o.n / total);
        n = total;
        min = Math.min(min, o.min);
        max = Math.max(max, o.max);
        zeros += o.zeros;
      }
      missing += o.missing;
      invalid += o.invalid;
    }

    /** Serializes the statistics as one comma-separated Text value for the shuffle. */
    String encode() {
      return n + "," + missing + "," + invalid + "," + zeros + "," + min + "," + max + ","
          + mean + "," + m2;
    }

    /** Inverse of encode(), used by the reducer. */
    static Moments decode(String s) {
      String[] p = s.split(",");
      Moments m = new Moments();
      m.n = Long.parseLong(p[0]);
      m.missing = Long.parseLong(p[1]);
      m.invalid = Long.parseLong(p[2]);
      m.zeros = Long.parseLong(p[3]);
      m.min = Long.parseLong(p[4]);
      m.max = Long.parseLong(p[5]);
      m.mean = Double.parseDouble(p[6]);
      m.m2 = Double.parseDouble(p[7]);
      return m;
    }
  }

  /** Aggregates one input split in memory and emits the partial results in cleanup(). */
  public static class ProfileMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Moments[] moments = new Moments[KRCommon.NUM_COLUMNS];
    // value -> count, only for the columns in KRCommon.FREQ_COLUMNS (null for the others)
    @SuppressWarnings("unchecked")
    private final Map<Long, Long>[] freq = new HashMap[KRCommon.NUM_COLUMNS];
    private String source;   // short name of the file this split comes from
    private long sourceRows; // data rows read from that file by this mapper

    @Override
    protected void setup(Context context) {
      for (int i = 0; i < KRCommon.NUM_COLUMNS; i++) {
        moments[i] = new Moments();
      }
      for (int c : KRCommon.FREQ_COLUMNS) {
        freq[c] = new HashMap<Long, Long>();
      }
      // each split belongs to exactly one file, so the source name is fixed per mapper
      source = KRCommon.sourceName(((FileSplit) context.getInputSplit()).getPath().getName());
    }

    @Override
    public void map(LongWritable key, Text value, Context context) {
      String line = value.toString();
      context.getCounter(Rows.TOTAL_LINES).increment(1);
      if (KRCommon.isHeader(line)) {
        context.getCounter(Rows.HEADER_LINES).increment(1);
        return;
      }
      // structural check: exactly 19 fields
      String[] f = KRCommon.split(line);
      if (f.length != KRCommon.NUM_COLUMNS) {
        context.getCounter(Rows.MALFORMED_COLUMN_COUNT).increment(1);
        return;
      }
      context.getCounter(Rows.DATA_ROWS).increment(1);
      sourceRows++;

      // update the statistics of every column with this row's value
      Long[] v = new Long[KRCommon.NUM_COLUMNS];
      for (int i = 0; i < KRCommon.NUM_COLUMNS; i++) {
        if (KRCommon.isMissing(f[i])) {
          moments[i].missing++;
          continue;
        }
        v[i] = KRCommon.parseLong(f[i]);
        if (v[i] == null) {
          moments[i].invalid++;
          continue;
        }
        moments[i].add(v[i]);
        if (freq[i] != null) {
          Long c = freq[i].get(v[i]);
          freq[i].put(v[i], c == null ? 1L : c + 1L);
        }
      }

      // date / hourmin are hour-bucket labels; compare them with the exact timestamp
      Long ts = v[KRCommon.TIME_MS];
      if (ts != null) {
        if (ts < KRCommon.TS_MIN_MS || ts >= KRCommon.TS_MAX_MS) {
          context.getCounter(Rows.TIME_MS_OUTSIDE_RANGE).increment(1);
        }
        java.time.ZonedDateTime z = java.time.Instant.ofEpochMilli(ts).atZone(KRCommon.CN_ZONE);
        if (v[KRCommon.DATE] != null && v[KRCommon.DATE] != KRCommon.dateOf(ts)) {
          context.getCounter(Rows.DATE_LABEL_MISMATCH).increment(1);
        }
        if (v[KRCommon.HOURMIN] != null && v[KRCommon.HOURMIN] != z.getHour() * 100L) {
          context.getCounter(Rows.HOURMIN_LABEL_MISMATCH).increment(1);
        }
      }
    }

    /** Emits this mapper's partial statistics once, after its whole split has been read. */
    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
      for (int i = 0; i < KRCommon.NUM_COLUMNS; i++) {
        String col = String.format("%02d|%s", i, KRCommon.COLUMNS[i]);
        context.write(new Text("S|" + col), new Text(moments[i].encode()));
        if (freq[i] != null) {
          Text k = new Text("F|" + col);
          for (Map.Entry<Long, Long> e : freq[i].entrySet()) {
            context.write(k, new Text(e.getKey() + "," + e.getValue()));
          }
        }
      }
      if (sourceRows > 0) {
        context.write(new Text("R|" + source), new Text(Long.toString(sourceRows)));
      }
    }
  }

  /** Merges the partial results of all mappers into the final per-column profile. */
  public static class ProfileReducer extends Reducer<Text, Text, Text, Text> {

    /** Columns with at most this many distinct values get their full distribution printed. */
    private static final int MAX_PRINTED_DISTINCT = 40;

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {
      String k = key.toString();
      char type = k.charAt(0);    // S, F or R
      String name = k.substring(2);
      if (name.length() > 3 && name.charAt(2) == '|') {
        name = name.substring(3); // drop the "NN|" ordering prefix
      }

      if (type == 'R') {
        // rows per source file: sum over mappers
        long total = 0;
        for (Text t : values) {
          total += Long.parseLong(t.toString());
        }
        context.write(new Text("ROWS_PER_SOURCE\t" + name), new Text(Long.toString(total)));

      } else if (type == 'S') {
        // moments: merge the per-mapper statistics, then report the sample standard deviation
        Moments m = new Moments();
        for (Text t : values) {
          m.merge(Moments.decode(t.toString()));
        }
        double std = m.n > 1 ? Math.sqrt(m.m2 / (m.n - 1)) : 0.0;
        String out = String.format(
            "count=%d\tmissing=%d\tnon_integer=%d\tzeros=%d\tmin=%d\tmax=%d\tmean=%.4f\tstddev=%.4f",
            m.n, m.missing, m.invalid, m.zeros, m.min, m.max, m.mean, std);
        context.write(new Text("STATS\t" + name), new Text(out));

      } else if (type == 'F') {
        // frequencies: add up the per-mapper counts in a sorted map (value -> count)
        TreeMap<Long, Long> freq = new TreeMap<Long, Long>();
        for (Text t : values) {
          String[] p = t.toString().split(",");
          long v = Long.parseLong(p[0]);
          long c = Long.parseLong(p[1]);
          Long old = freq.get(v);
          freq.put(v, old == null ? c : old + c);
        }
        // total count and the most frequent value (mode)
        long n = 0;
        long modeValue = 0;
        long modeCount = -1;
        for (Map.Entry<Long, Long> e : freq.entrySet()) {
          n += e.getValue();
          if (e.getValue() > modeCount) {
            modeCount = e.getValue();
            modeValue = e.getKey();
          }
        }
        // exact quantiles from the sorted frequency table
        String out = String.format("distinct=%d\tmode=%d (x%d)\tp25=%d\tmedian=%d\tp75=%d\tp99=%d",
            freq.size(), modeValue, modeCount,
            percentile(freq, n, 0.25), percentile(freq, n, 0.50),
            percentile(freq, n, 0.75), percentile(freq, n, 0.99));
        context.write(new Text("QUANTILES\t" + name), new Text(out));
        // full distribution for flags and other low-cardinality columns
        if (freq.size() <= MAX_PRINTED_DISTINCT) {
          for (Map.Entry<Long, Long> e : freq.entrySet()) {
            context.write(new Text("DISTRIBUTION\t" + name + "=" + e.getKey()),
                new Text(String.format("%d\t%.4f%%", e.getValue(), 100.0 * e.getValue() / n)));
          }
        }
      }
    }

    /**
     * Nearest-rank percentile from a sorted value -> count map: the smallest value whose
     * cumulative count reaches ceil(q * n). Also used by Job 3.
     */
    static long percentile(TreeMap<Long, Long> freq, long n, double q) {
      long rank = Math.max(1L, (long) Math.ceil(q * n));
      long seen = 0;
      for (Map.Entry<Long, Long> e : freq.entrySet()) {
        seen += e.getValue();
        if (seen >= rank) {
          return e.getKey();
        }
      }
      return freq.isEmpty() ? 0 : freq.lastKey();
    }
  }

  /** Driver: configures the job, runs it and saves the row counters next to the output. */
  @Override
  public int run(String[] args) throws Exception {
    if (args.length != 2) {
      System.err.println("Usage: KuaiRandProfile <input path> <output path>");
      return -1;
    }
    Configuration conf = getConf();
    Path out = new Path(args[1]);
    FileSystem.get(conf).delete(out, true); // allow re-runs: remove an old output directory

    Job job = Job.getInstance(conf, "KuaiRand column profile");
    job.setJarByClass(KuaiRandProfile.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, out);
    job.setMapperClass(ProfileMapper.class);
    job.setReducerClass(ProfileReducer.class);
    job.setNumReduceTasks(1); // a few hundred keys: one sorted report file
    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(Text.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);
    boolean ok = job.waitForCompletion(true);
    if (ok) {
      // print the row counters and store them in HDFS as <output>/_counters.txt
      StringBuilder sb = new StringBuilder("=== KuaiRandProfile row counters ===\n");
      for (Rows r : Rows.values()) {
        sb.append(r.name()).append('\t').append(job.getCounters().findCounter(r).getValue()).append('\n');
      }
      System.out.print(sb);
      KRCommon.writeText(conf, new Path(out, "_counters.txt"), sb.toString());
    }
    return ok ? 0 : 1;
  }

  /** ToolRunner parses generic options such as -D before calling run(). */
  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new KuaiRandProfile(), args));
  }
}
