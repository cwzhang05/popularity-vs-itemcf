import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.TimeZone;

/*
 * KuaiRandSchema: what every job needs to know about the input files, kept in one place.
 *
 * The three interaction logs are CSV files. Each has one header line and then one row per
 * video shown to a user, with 19 integer columns in this order:
 *
 *    0 user_id          5 is_click     10 is_hate             15 comment_stay_time
 *    1 video_id         6 is_like      11 long_view           16 is_profile_enter
 *    2 date (yyyyMMdd)  7 is_follow    12 play_time_ms        17 is_rand
 *    3 hourmin (hhmm)   8 is_comment   13 duration_ms         18 tab
 *    4 time_ms          9 is_forward   14 profile_stay_time
 *
 * A mapper splits a line with split(",") and reads a column by its position, for example
 * fields[KuaiRandSchema.TIME_MS]. The positions are named here, so no job uses a bare number
 * such as fields[4], and a change of schema needs a change in this file only.
 *
 * This class is not a MapReduce job. It only holds constants and small helper methods
 * (all "static", so they are called as KuaiRandSchema.isHeader(line), without an object).
 */
public class KuaiRandSchema {

  // The column names in file order. COLUMNS[i] is the name of column i.
  public static final String[] COLUMNS = {
      "user_id", "video_id", "date", "hourmin", "time_ms",
      "is_click", "is_like", "is_follow", "is_comment", "is_forward", "is_hate", "long_view",
      "play_time_ms", "duration_ms", "profile_stay_time", "comment_stay_time",
      "is_profile_enter", "is_rand", "tab"
  };

  // A valid row has exactly this many fields.
  public static final int NUM_COLUMNS = 19;

  // Positions of the columns that the jobs read by name.
  public static final int USER_ID = 0;
  public static final int VIDEO_ID = 1;
  public static final int DATE = 2;      // day label, e.g. 20220422
  public static final int HOURMIN = 3;   // hour label, e.g. 1500 for 15:00
  public static final int TIME_MS = 4;   // exact time of the event, in milliseconds since 1970
  public static final int IS_LIKE = 6;   // 1 = the user liked the video (our positive signal)

  /*
   * The study period. The dataset documentation says the logs cover 8 April to 8 May 2022,
   * so the date label must lie between these two values.
   */
  public static final long DATE_MIN = 20220408L;
  public static final long DATE_MAX = 20220508L;

  /*
   * The allowed range of time_ms: from 7 April 2022 00:00 to 9 May 2022 00:00, China time.
   * It starts one day before DATE_MIN on purpose. Job 1 found that the date label is rounded
   * up to the next hour, so an event at 23:44 on 7 April carries the label 20220408. A range
   * that started on 8 April would wrongly reject those real events.
   * (1649260800000 ms = 2022-04-07 00:00 UTC+8; 1652025600000 ms = 2022-05-09 00:00 UTC+8.)
   */
  public static final long TS_MIN_MS = 1649260800000L;
  public static final long TS_MAX_MS = 1652025600000L;

  /*
   * Date formatting. Kuaishou is a Chinese app, so its date and hour labels are in China
   * time (time zone Asia/Shanghai, UTC+8). SimpleDateFormat turns a moment in time into text
   * in a chosen pattern and time zone; Long.parseLong then turns text such as "20220422"
   * back into a number that can be compared with the date column.
   */
  private static final TimeZone CHINA = TimeZone.getTimeZone("Asia/Shanghai");
  private static final SimpleDateFormat DAY = chinaFormat("yyyyMMdd");
  private static final SimpleDateFormat HOUR = chinaFormat("HH");
  private static final SimpleDateFormat READABLE = chinaFormat("yyyy-MM-dd HH:mm:ss");

  private static SimpleDateFormat chinaFormat(String pattern) {
    SimpleDateFormat format = new SimpleDateFormat(pattern);
    format.setTimeZone(CHINA);
    return format;
  }

  // True for the header line that starts each of the three files.
  public static boolean isHeader(String line) {
    return line.startsWith("user_id");
  }

  /*
   * Splits one CSV line into its fields. The -1 keeps empty fields at the end of the line:
   * "1,2," gives three fields ("1", "2", ""), while plain split(",") would drop the last
   * one. Without -1, a row with a missing last value would look like a row with 18 columns.
   */
  public static String[] split(String line) {
    return line.split(",", -1);
  }

  // True when a field is empty, i.e. the value is missing.
  public static boolean isMissing(String field) {
    return field.trim().isEmpty();
  }

  /*
   * Reads a field as a whole number. Returns null when the field is not a whole number
   * (for example "abc" or "1.5"), so the caller can count it as invalid instead of
   * crashing the task. Long (not int) is needed because time_ms values such as
   * 1650575715200 are larger than the int maximum of about 2.1 billion.
   */
  public static Long parseInteger(String field) {
    try {
      return Long.parseLong(field.trim());
    } catch (NumberFormatException e) {
      return null;
    }
  }

  // The China-time date of a timestamp, as a number in the same form as the date column.
  public static long chinaDate(long timeMs) {
    return Long.parseLong(DAY.format(new Date(timeMs)));
  }

  // The China-time hour (0-23) of a timestamp.
  public static long chinaHour(long timeMs) {
    return Long.parseLong(HOUR.format(new Date(timeMs)));
  }

  // A timestamp in seconds as readable China time, e.g. "2022-04-07 23:44:39 (UTC+8)".
  public static String readable(long seconds) {
    return READABLE.format(new Date(seconds * 1000L)) + " (UTC+8)";
  }
}
