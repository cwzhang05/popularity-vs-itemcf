import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * Shared constants and parsing helpers for the KuaiRand-1K MapReduce jobs.
 * All three jobs (KuaiRandProfile, KuaiRandClean, KuaiRandEntityProfile) use this class, so
 * the schema, the study period and the parsing rules are defined in exactly one place.
 *
 * Interaction log schema (19 comma-separated int64 columns, one header line per file):
 * user_id, video_id, date, hourmin, time_ms, is_click, is_like, is_follow, is_comment,
 * is_forward, is_hate, long_view, play_time_ms, duration_ms, profile_stay_time,
 * comment_stay_time, is_profile_enter, is_rand, tab
 */
public final class KRCommon {

  // utility class: no instances
  private KRCommon() {}

  /** Column names in file order; the index of a name is its position in a split CSV row. */
  public static final String[] COLUMNS = {
      "user_id", "video_id", "date", "hourmin", "time_ms",
      "is_click", "is_like", "is_follow", "is_comment", "is_forward", "is_hate", "long_view",
      "play_time_ms", "duration_ms", "profile_stay_time", "comment_stay_time",
      "is_profile_enter", "is_rand", "tab"
  };
  /** A valid raw row has exactly this many fields (19). */
  public static final int NUM_COLUMNS = COLUMNS.length;

  // positions of the columns that the jobs read by name
  public static final int USER_ID = 0;
  public static final int VIDEO_ID = 1;
  public static final int DATE = 2;      // yyyyMMdd label of the hour bucket
  public static final int HOURMIN = 3;   // hhmm label of the hour bucket (always hh00)
  public static final int TIME_MS = 4;   // exact event time, epoch milliseconds
  public static final int IS_LIKE = 6;   // the positive signal used by the project
  public static final int IS_RAND = 17;  // 1 = randomly exposed video (random-exposure log)
  public static final int TAB = 18;      // UI scenario, 0..14

  /** 0/1 flag columns. */
  public static final int[] FLAG_COLUMNS = {5, 6, 7, 8, 9, 10, 11, 16, 17};

  /**
   * Columns whose full value frequency is gathered by Job 1 (needed for an exact median,
   * quartiles, mode and distinct count). These are all columns except user_id, video_id and
   * time_ms, whose number of distinct values is too large to keep in memory per mapper.
   */
  public static final int[] FREQ_COLUMNS = {2, 3, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18};

  /** Study period by the dataset's own date label (yyyyMMdd). */
  public static final long DATE_MIN = 20220408L;
  public static final long DATE_MAX = 20220508L;

  /**
   * Sanity range for time_ms: 2022-04-07 00:00 to 2022-05-09 00:00, Asia/Shanghai (UTC+8), in epoch ms.
   * The date/hourmin columns are hour-bucket labels that are rounded up, so events logged late on
   * 2022-04-07 carry the label 20220408; the range therefore starts one day before DATE_MIN.
   */
  public static final long TS_MIN_MS = 1649260800000L;
  public static final long TS_MAX_MS = 1652025600000L;

  /** Kuaishou is a Chinese app; the date labels follow China time (UTC+8). */
  public static final ZoneId CN_ZONE = ZoneId.of("Asia/Shanghai");
  private static final DateTimeFormatter YYYYMMDD = DateTimeFormatter.ofPattern("yyyyMMdd");
  private static final DateTimeFormatter READABLE = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

  /** True for the header line of a log file (each of the three files starts with one). */
  public static boolean isHeader(String line) {
    return line.startsWith("user_id");
  }

  /**
   * Splits a CSV line into exactly the fields present (the logs contain no quoted fields).
   * The -1 limit keeps trailing empty fields so that missing values are detected.
   */
  public static String[] split(String line) {
    return line.split(",", -1);
  }

  /** Parses a field as a long; returns null when it is empty or not an integer. */
  public static Long parseLong(String s) {
    if (s == null) {
      return null;
    }
    String t = s.trim();
    if (t.isEmpty()) {
      return null;
    }
    try {
      return Long.parseLong(t);
    } catch (NumberFormatException e) {
      // some exports write integers as 123.0; accept them only if there is no fractional part
      try {
        double d = Double.parseDouble(t);
        if (Double.isNaN(d) || Double.isInfinite(d) || d != Math.rint(d)) {
          return null;
        }
        return (long) d;
      } catch (NumberFormatException e2) {
        return null; // not a number at all
      }
    }
  }

  /** True when a field is empty or holds a textual missing marker ("null", "NaN"). */
  public static boolean isMissing(String s) {
    if (s == null) {
      return true;
    }
    String t = s.trim();
    return t.isEmpty() || t.equalsIgnoreCase("null") || t.equalsIgnoreCase("nan");
  }

  /** yyyyMMdd date (Asia/Shanghai) for an epoch-ms timestamp; compared with the date label. */
  public static long dateOf(long epochMs) {
    return Long.parseLong(Instant.ofEpochMilli(epochMs).atZone(CN_ZONE).format(YYYYMMDD));
  }

  /** Human-readable China time for an epoch-ms timestamp, used in the time-range output. */
  public static String readable(long epochMs) {
    return Instant.ofEpochMilli(epochMs).atZone(CN_ZONE).format(READABLE) + " (UTC+8)";
  }

  /** Writes a small text file (e.g. job counters) into HDFS, overwriting it. */
  public static void writeText(org.apache.hadoop.conf.Configuration conf,
      org.apache.hadoop.fs.Path path, String text) throws java.io.IOException {
    org.apache.hadoop.fs.FileSystem fs = path.getFileSystem(conf);
    try (org.apache.hadoop.fs.FSDataOutputStream out = fs.create(path, true)) {
      out.write(text.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
  }

  /** Short name of the source log, e.g. "log_standard_4_08_to_4_21_1k.csv" -> "standard_4_08_to_4_21". */
  public static String sourceName(String fileName) {
    String s = fileName;
    if (s.startsWith("log_")) {
      s = s.substring(4);
    }
    if (s.endsWith(".csv")) {
      s = s.substring(0, s.length() - 4);
    }
    if (s.endsWith("_1k")) {
      s = s.substring(0, s.length() - 3);
    }
    return s;
  }
}
