package yelp;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.MathContext;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job P4 - descriptive statistics for every column (count, missing, distinct, min, quartiles, median, max, mean,
 * standard deviation, most frequent value).
 *
 *   hadoop jar yelp-mr.jar yelp.ColumnStatsJob -D yelp.file=review|business|business_clean|tip|checkin <input> <output>
 *
 * Two MapReduce stages, run one after the other by this driver:
 *   Stage 1 (histograms) -> <output>_hist
 *     Mapper: checks each column of each record and counts, with in-mapper combining (emitted in cleanup()):
 *       col \t S \t status   status = valid | missing (field absent) | null | empty | bad_type | out_of_range
 *       col \t N \t number   value histogram of a numeric column, or of a text column's length in characters
 *                            (dates are counted per day, so date statistics are exact to the day)
 *       col \t V \t text     value histogram of a categorical column (for distinct counts and top values)
 *     Combiner = reducer: adds the counts (associative and commutative, same types in and out).
 *   Stage 2 (summary) -> <output>
 *     Mapper: groups the histogram lines by column. Reducer (1, so the result is one file): computes the exact
 *     statistics of each column from its histogram. A histogram has at most a few hundred thousand distinct
 *     values per column, so it fits in memory, unlike the 7 million raw records.
 *
 * Output line (tab-separated): column, order, kind, rows, valid, missing, null, empty, bad_type, out_of_range,
 *   distinct, min, q1, median, q3, max, mean, stdev, mode (count), top values (count).
 *   Kinds: text (statistics of the length), num, date, dates (each time in a list, e.g. check-ins), object (number of keys),
 *   derived (computed from another column, e.g. word count), values (each item of a list column).
 */
public class ColumnStatsJob extends Configured implements Tool {

    /** column name -> kind, in schema order, for each input file. */
    static Map<String, String> columns(String file) {
        Map<String, String> c = new LinkedHashMap<>();
        if ("review".equals(file)) {
            c.put("review_id", "text"); c.put("user_id", "text"); c.put("business_id", "text");
            c.put("stars", "num"); c.put("useful", "num"); c.put("funny", "num"); c.put("cool", "num");
            c.put("text", "text"); c.put("text_words", "derived");
            c.put("date", "date"); c.put("date_hour", "derived");
        } else if ("tip".equals(file)) {
            c.put("user_id", "text"); c.put("business_id", "text"); c.put("text", "text");
            c.put("date", "date"); c.put("compliment_count", "num");
        } else if ("checkin".equals(file)) {                        // date = one string of comma-separated times
            c.put("business_id", "text"); c.put("date", "text");
            c.put("checkins_per_business", "derived"); c.put("checkin_time", "dates");
        } else {                                                    // business or business_clean
            c.put("business_id", "text"); c.put("name", "text");
            if ("business".equals(file)) c.put("address", "text");
            c.put("city", "text"); c.put("state", "text"); c.put("postal_code", "text");
            c.put("latitude", "num"); c.put("longitude", "num"); c.put("stars", "num");
            c.put("review_count", "num"); c.put("is_open", "num");
            if ("business".equals(file)) c.put("attributes", "object");
            c.put("categories", "text"); c.put("category_count", "derived"); c.put("category", "values");
            if ("business".equals(file)) c.put("hours", "object");
        }
        return c;
    }

    /** Columns of BusinessCleanJob output, in order ("\N" = missing). */
    static final String[] CLEAN_BUSINESS_FIELDS = {"business_id", "name", "city", "state", "postal_code",
            "latitude", "longitude", "stars", "review_count", "is_open", "categories"};

    // ------------------------------------------------------------------------------------------------ stage 1
    public static class ColumnMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Map<String, long[]> counts = new HashMap<>();
        private String file;

        @Override
        protected void setup(Context ctx) {
            file = ctx.getConfiguration().get("yelp.file", "review");
            if (!(file.equals("review") || file.equals("business") || file.equals("business_clean")
                    || file.equals("tip") || file.equals("checkin"))) {
                throw new IllegalArgumentException("yelp.file must be review, business, business_clean, tip, or checkin");
            }
        }

        private void count(String col, char kind, String value) {
            String k = col + "\t" + kind + "\t" + value;
            long[] c = counts.get(k);
            if (c == null) counts.put(k, new long[] {1});
            else c[0]++;
        }

        private void status(String col, String s) {
            count(col, 'S', s);
        }

        private void number(String col, double v) {
            count(col, 'N', ColumnStatsJob.number(v));
        }

        private void value(String col, String v) {
            count(col, 'V', v.replace('\t', ' ').replace('\n', ' ').replace('\r', ' '));
        }

        /** Records missing / null / bad_type / empty; returns the value if it has the expected type and is not empty. */
        private Object present(Map<String, Object> r, String col, Class<?> type) {
            if (!r.containsKey(col)) { status(col, "missing"); return null; }
            Object v = r.get(col);
            if (v == null) { status(col, "null"); return null; }
            if (!type.isInstance(v)) { status(col, "bad_type"); return null; }
            if ((v instanceof String && ((String) v).trim().isEmpty()) || (v instanceof Map && ((Map<?, ?>) v).isEmpty())) {
                status(col, "empty");
                return null;
            }
            return v;
        }

        /** Text column: statistics of the length in characters; optionally also the value histogram. */
        private String text(Map<String, Object> r, String col, boolean values) {
            String s = (String) present(r, col, String.class);
            if (s == null) return null;
            status(col, "valid");
            number(col, s.codePointCount(0, s.length()));
            if (values) value(col, s.trim());
            return s;
        }

        /** Numeric column with its allowed range; values outside it are counted as out_of_range but kept in the statistics. */
        private void num(Map<String, Object> r, String col, double lo, double hi, double step) {
            Number n = (Number) present(r, col, Number.class);
            if (n == null) return;
            double d = n.doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) { status(col, "bad_type"); return; }
            status(col, "valid");
            number(col, d);
            if (d < lo || d > hi || (step > 0 && d / step != Math.rint(d / step))) status(col, "out_of_range");
        }

        private void object(Map<String, Object> r, String col) {
            Map<?, ?> m = (Map<?, ?>) present(r, col, Map.class);
            if (m == null) return;
            status(col, "valid");
            number(col, m.size());
        }

        @Override
        public void map(LongWritable key, Text line, Context ctx) {
            String s = line.toString();
            if (s.trim().isEmpty()) return;
            ctx.getCounter(YelpRecords.COUNTER_GROUP, "p4_records").increment(1);
            Map<String, Object> r;
            try {
                r = file.equals("business_clean") ? fromCleanBusiness(s) : YelpRecords.json(s);
            } catch (YelpRecords.BadRecord e) {
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "p4_malformed_records").increment(1);
                for (String col : columns(file).keySet()) {
                    String kind = columns(file).get(col);
                    if (!kind.equals("derived") && !kind.equals("values")) status(col, "bad_type");
                }
                return;
            }
            if (file.equals("review")) review(r);
            else if (file.equals("tip")) tip(r);
            else if (file.equals("checkin")) checkin(r);
            else business(r);
        }

        /** Date column "YYYY-MM-DD hh:mm:ss": statistics per day; returns the time in seconds, or null. */
        private Long date(Map<String, Object> r, String col) {
            String d = (String) present(r, col, String.class);
            if (d == null) return null;
            Long ts = YelpRecords.dateSeconds(d);
            if (ts == null) {
                status(col, "bad_type");
                return null;
            }
            status(col, "valid");
            if (ts < YelpRecords.TS_MIN || ts > YelpRecords.TS_MAX) status(col, "out_of_range");
            number(col, Math.floorDiv(ts, 86400L));
            return ts;
        }

        private void tip(Map<String, Object> r) {
            text(r, "user_id", false);
            text(r, "business_id", false);
            text(r, "text", false);
            date(r, "date");
            num(r, "compliment_count", 0, Double.MAX_VALUE, 1);
        }

        /** One business per record; "date" lists all its check-in times, separated by commas. */
        private void checkin(Map<String, Object> r) {
            text(r, "business_id", true);
            String times = text(r, "date", false);
            if (times == null) return;
            int n = 0;
            for (String t : times.split(",")) {
                if (t.trim().isEmpty()) continue;
                Long ts = YelpRecords.dateSeconds(t);
                if (ts == null) {
                    status("checkin_time", "bad_type");
                    continue;
                }
                n++;
                status("checkin_time", "valid");
                if (ts < YelpRecords.TS_MIN || ts > YelpRecords.TS_MAX) status("checkin_time", "out_of_range");
                number("checkin_time", Math.floorDiv(ts, 86400L));
            }
            number("checkins_per_business", n);
        }

        private void review(Map<String, Object> r) {
            text(r, "review_id", false);
            text(r, "user_id", false);
            text(r, "business_id", false);
            num(r, "stars", 1, 5, 1);
            for (String v : new String[] {"useful", "funny", "cool"}) num(r, v, 0, Double.MAX_VALUE, 1);
            String t = text(r, "text", false);
            if (t != null) number("text_words", words(t));
            String d = (String) present(r, "date", String.class);
            if (d != null) {
                Long ts = YelpRecords.dateSeconds(d);
                if (ts == null) {
                    status("date", "bad_type");
                } else {
                    status("date", "valid");
                    if (ts < YelpRecords.TS_MIN || ts > YelpRecords.TS_MAX) status("date", "out_of_range");
                    number("date", Math.floorDiv(ts, 86400L));         // day number (days since 1970-01-01)
                    number("date_hour", Math.floorMod(ts, 86400L) / 3600);
                }
            }
        }

        private void business(Map<String, Object> r) {
            text(r, "business_id", true);
            text(r, "name", true);
            if (file.equals("business")) text(r, "address", true);
            text(r, "city", true);
            text(r, "state", true);
            text(r, "postal_code", true);
            num(r, "latitude", -90, 90, 0);
            num(r, "longitude", -180, 180, 0);
            num(r, "stars", 1, 5, 0.5);
            num(r, "review_count", 0, Double.MAX_VALUE, 1);
            num(r, "is_open", 0, 1, 1);
            if (file.equals("business")) object(r, "attributes");
            String cats = text(r, "categories", false);
            if (cats != null) {
                Collection<String> items = categories(cats);
                number("category_count", items.size());
                for (String c : items) value("category", c);
            }
            if (file.equals("business")) object(r, "hours");
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            Text k = new Text();
            LongWritable v = new LongWritable();
            for (Map.Entry<String, long[]> e : counts.entrySet()) {
                k.set(e.getKey());
                v.set(e.getValue()[0]);
                ctx.write(k, v);
            }
        }
    }

    /** Stage 1 combiner and reducer: adds the counts. */
    public static class SumReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context ctx) throws IOException, InterruptedException {
            long n = 0;
            for (LongWritable v : values) n += v.get();
            ctx.write(key, new LongWritable(n));
        }
    }

    // ------------------------------------------------------------------------------------------------ stage 2
    /** "col \t kind \t value \t count" -> col, "kind \t value \t count". */
    public static class HistogramMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text col = new Text(), rest = new Text();

        @Override
        public void map(LongWritable key, Text line, Context ctx) throws IOException, InterruptedException {
            String s = line.toString();
            int tab = s.indexOf('\t');
            if (tab <= 0) return;
            col.set(s.substring(0, tab));
            rest.set(s.substring(tab + 1));
            ctx.write(col, rest);
        }
    }

    public static class SummaryReducer extends Reducer<Text, Text, Text, Text> {
        private Map<String, String> kinds;
        private List<String> order;

        @Override
        protected void setup(Context ctx) {
            kinds = columns(ctx.getConfiguration().get("yelp.file", "review"));
            order = new ArrayList<>(kinds.keySet());
        }

        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            String col = key.toString();
            Map<String, Long> st = new HashMap<>();
            TreeMap<Double, Long> num = new TreeMap<>();
            Map<String, Long> val = new HashMap<>();
            for (Text t : values) {
                String s = t.toString();
                int a = s.indexOf('\t'), b = s.lastIndexOf('\t');
                if (a < 0 || b <= a) continue;
                char kind = s.charAt(0);
                String v = s.substring(a + 1, b);
                long n = Long.parseLong(s.substring(b + 1));
                if (kind == 'S') st.merge(v, n, Long::sum);
                else if (kind == 'N') num.merge(Double.parseDouble(v), n, Long::sum);
                else if (kind == 'V') val.merge(v, n, Long::sum);
            }
            String kind = kinds.getOrDefault(col, "?");
            long missing = st.getOrDefault("missing", 0L), nul = st.getOrDefault("null", 0L);
            long empty = st.getOrDefault("empty", 0L), bad = st.getOrDefault("bad_type", 0L);
            long valid = st.getOrDefault("valid", 0L), out = st.getOrDefault("out_of_range", 0L);
            long rows = valid + missing + nul + empty + bad;
            if (st.isEmpty()) {                                   // derived / values columns: no status counts
                rows = 0;
                for (long n : (kind.equals("values") ? val.values() : num.values())) rows += n;
                valid = rows;
            }
            List<String> f = new ArrayList<>();
            f.add(String.format(Locale.ROOT, "%02d", order.indexOf(col) + 1));
            f.add(kind);
            for (long n : new long[] {rows, valid, missing, nul, empty, bad, out}) f.add(Long.toString(n));
            f.add(val.isEmpty() ? (kind.equals("text") ? "" : Integer.toString(num.size())) : Integer.toString(val.size()));
            f.addAll(numericStats(num, kind.equals("date") || kind.equals("dates")));
            f.add(top(val, 5));
            ctx.write(key, new Text(String.join("\t", f)));
        }
    }

    /** min, q1, median, q3, max, mean, stdev, mode from an exact histogram (nearest-rank quantiles, sample stdev). */
    static List<String> numericStats(TreeMap<Double, Long> h, boolean date) {
        List<String> out = new ArrayList<>();
        long n = 0;
        double sum = 0;
        for (Map.Entry<Double, Long> e : h.entrySet()) {
            n += e.getValue();
            sum += e.getKey() * e.getValue();
        }
        if (n == 0) {
            for (int i = 0; i < 8; i++) out.add("");
            return out;
        }
        double mean = sum / n, ss = 0, mode = h.firstKey();
        long modeCount = -1;
        for (Map.Entry<Double, Long> e : h.entrySet()) {
            ss += e.getValue() * (e.getKey() - mean) * (e.getKey() - mean);
            if (e.getValue() > modeCount) { modeCount = e.getValue(); mode = e.getKey(); }
        }
        double[] qs = {0.25, 0.5, 0.75};
        double[] qv = new double[3];
        for (int i = 0; i < 3; i++) {
            long target = Math.max(1, (long) Math.ceil(qs[i] * n)), cum = 0;
            for (Map.Entry<Double, Long> e : h.entrySet()) {
                cum += e.getValue();
                if (cum >= target) { qv[i] = e.getKey(); break; }
            }
        }
        double stdev = n > 1 ? Math.sqrt(ss / (n - 1)) : 0;
        for (double v : new double[] {h.firstKey(), qv[0], qv[1], qv[2], h.lastKey()}) out.add(date ? day(v) : number(v));
        out.add(date ? day(Math.rint(mean)) : String.format(Locale.ROOT, "%.4f", mean));
        out.add(String.format(Locale.ROOT, "%.4f", stdev));      // dates: in days
        out.add((date ? day(mode) : number(mode)) + " (" + modeCount + ")");
        return out;
    }

    static String top(Map<String, Long> val, int k) {
        List<Map.Entry<String, Long>> e = new ArrayList<>(val.entrySet());
        e.sort((a, b) -> b.getValue().equals(a.getValue()) ? a.getKey().compareTo(b.getKey()) : Long.compare(b.getValue(), a.getValue()));
        List<String> parts = new ArrayList<>();
        for (int i = 0; i < Math.min(k, e.size()); i++) parts.add(e.get(i).getKey() + " (" + e.get(i).getValue() + ")");
        return String.join("; ", parts);
    }

    static String number(double v) {
        if (v == Math.rint(v) && Math.abs(v) < 1e15) return Long.toString((long) v);
        return new BigDecimal(v).round(new MathContext(10)).stripTrailingZeros().toPlainString();
    }

    static String day(double epochDay) {
        return LocalDate.ofEpochDay((long) epochDay).toString();
    }

    static int words(String t) {
        int n = 0;
        boolean in = false;
        for (int i = 0; i < t.length(); i++) {
            boolean space = Character.isWhitespace(t.charAt(i));
            if (!space && !in) n++;
            in = !space;
        }
        return n;
    }

    /** "Doctors, Health & Medical" (raw) or "Doctors;Health & Medical" (cleaned) -> distinct trimmed items. */
    static Collection<String> categories(String s) {
        LinkedHashSet<String> out = new LinkedHashSet<>();
        for (String c : s.split("[,;]")) {
            String t = c.trim();
            if (!t.isEmpty()) out.add(t);
        }
        return out;
    }

    /** One line of BusinessCleanJob output -> the same field map a raw business record gives. */
    static Map<String, Object> fromCleanBusiness(String line) throws YelpRecords.BadRecord {
        String[] f = line.split("\t", -1);
        if (f.length != CLEAN_BUSINESS_FIELDS.length) throw new YelpRecords.BadRecord("malformed_clean_row");
        Map<String, Object> r = new LinkedHashMap<>();
        for (int i = 0; i < f.length; i++) {
            String name = CLEAN_BUSINESS_FIELDS[i];
            Object v = f[i].equals("\\N") ? null : f[i];
            if (v != null && (name.equals("latitude") || name.equals("longitude") || name.equals("stars")
                    || name.equals("review_count") || name.equals("is_open"))) {
                try {
                    v = Double.parseDouble(f[i]);
                } catch (NumberFormatException e) {
                    // left as text: counted as bad_type
                }
            }
            r.put(name, v);
        }
        return r;
    }

    // ------------------------------------------------------------------------------------------------ driver
    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: yelp.ColumnStatsJob -D yelp.file=review|business|business_clean|tip|checkin <input> <output>");
            return 2;
        }
        String file = getConf().get("yelp.file", "review");
        Path hist = new Path(args[1] + "_hist");

        Job h = Job.getInstance(getConf(), "yelp-P4-columns-" + file + "-histograms");
        h.setJarByClass(ColumnStatsJob.class);
        h.setMapperClass(ColumnMapper.class);
        h.setCombinerClass(SumReducer.class);
        h.setReducerClass(SumReducer.class);
        h.setNumReduceTasks(4);
        h.setOutputKeyClass(Text.class);
        h.setOutputValueClass(LongWritable.class);
        FileInputFormat.addInputPath(h, new Path(args[0]));
        FileOutputFormat.setOutputPath(h, hist);
        if (!h.waitForCompletion(true)) return 1;

        Job s = Job.getInstance(getConf(), "yelp-P4-columns-" + file + "-summary");
        s.setJarByClass(ColumnStatsJob.class);
        s.setMapperClass(HistogramMapper.class);
        s.setReducerClass(SummaryReducer.class);
        s.setNumReduceTasks(1);                                    // one small file, one line per column
        s.setOutputKeyClass(Text.class);
        s.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(s, hist);
        FileOutputFormat.setOutputPath(s, new Path(args[1]));
        return s.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new ColumnStatsJob(), args));
    }
}
