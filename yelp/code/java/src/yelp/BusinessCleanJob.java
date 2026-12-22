package yelp;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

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
 * Job C2 - cleaning of the business table: handles missing and malformed values field by field.
 *
 *   hadoop jar yelp-mr.jar yelp.BusinessCleanJob <business input> <output>
 *
 * Output (tab-separated, "\N" = missing, the NULL marker Hive reads):
 *   business_id, name, city, state, postal_code, latitude, longitude, stars, review_count, is_open, categories
 *
 * Rules (each one has a counter, so the report can show how many values it changed):
 *   record that is not valid JSON                      -> dropped              dropped_malformed_json
 *   business_id missing, empty, or containing tab / |   -> dropped              dropped_bad_business_id
 *   text field missing, null, not text, or empty        -> \N                   missing_<field>
 *   text field with extra spaces, tabs, or line breaks  -> trimmed, one space   whitespace_fixed_<field>
 *   state in lower case                                 -> upper case           state_uppercased
 *   state not two letters (e.g. "XMS")                  -> kept, counted        state_nonstandard
 *   latitude / longitude missing or out of range        -> \N                   missing_ / invalid_<field>
 *   stars not in 1-5 in steps of 0.5                    -> \N                   invalid_stars
 *   review_count negative or not a whole number         -> \N                   invalid_review_count
 *   is_open not 0 or 1                                  -> \N                   invalid_is_open
 *   categories: split on commas, trimmed, duplicates and empty items removed, joined with ";"   categories_fixed
 *   the same business_id more than once                 -> one row kept (the one with the highest review_count)
 *                                                                               duplicate_business_ids
 * Mapper: business_id -> cleaned row. Reducer (1, one output file): keeps one row per business_id. There is no
 * combiner: duplicates must be counted once, over all copies, in the reducer.
 */
public class BusinessCleanJob extends Configured implements Tool {
    static final String NULL = "\\N";

    public static class BusinessCleanMapper extends Mapper<LongWritable, Text, Text, Text> {
        private Context ctx;

        private void count(String name) {
            ctx.getCounter(YelpRecords.COUNTER_GROUP, name).increment(1);
        }

        /** Text field: \N if missing or empty; otherwise trimmed with runs of whitespace replaced by one space. */
        private String text(Map<String, Object> r, String field) {
            Object v = r.get(field);
            if (!(v instanceof String) || ((String) v).trim().isEmpty()) {
                count("missing_" + field);
                return NULL;
            }
            String s = (String) v, t = s.trim().replaceAll("\\s+", " ");
            if (!t.equals(s)) count("whitespace_fixed_" + field);
            return t;
        }

        /** Numeric field: \N if missing, not a number, or outside [lo, hi] / not a multiple of step. */
        private String num(Map<String, Object> r, String field, double lo, double hi, double step) {
            Object v = r.get(field);
            if (!(v instanceof Number)) {
                count((v == null ? "missing_" : "invalid_") + field);
                return NULL;
            }
            double d = ((Number) v).doubleValue();
            if (Double.isNaN(d) || d < lo || d > hi || (step > 0 && d / step != Math.rint(d / step))) {
                count("invalid_" + field);
                return NULL;
            }
            return ColumnStatsJob.number(d);
        }

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            ctx = context;
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            Map<String, Object> r;
            String id;
            try {
                r = YelpRecords.json(line);
            } catch (YelpRecords.BadRecord e) {
                count("dropped_malformed_json");
                return;
            }
            try {
                id = YelpRecords.id(r.get("business_id"), "missing_business_id");
            } catch (YelpRecords.BadRecord e) {
                count("dropped_bad_business_id");
                return;
            }
            String state = text(r, "state");
            if (!state.equals(NULL)) {
                String up = state.toUpperCase(java.util.Locale.ROOT);
                if (!up.equals(state)) count("state_uppercased");
                state = up;
                if (!state.matches("[A-Z]{2}")) count("state_nonstandard");
            }
            String cats = NULL;
            Object c = r.get("categories");
            if (c instanceof String && !((String) c).trim().isEmpty()) {
                int rawItems = ((String) c).split(",", -1).length;
                Collection<String> items = ColumnStatsJob.categories((String) c);   // trimmed, no empty or repeated items
                if (items.size() != rawItems) count("categories_fixed");
                cats = items.isEmpty() ? NULL : String.join(";", items).replaceAll("\\s+", " ");
            }
            if (cats.equals(NULL)) count("missing_categories");
            List<String> f = new ArrayList<>();
            f.add(text(r, "name"));
            f.add(text(r, "city"));
            f.add(state);
            f.add(text(r, "postal_code"));
            f.add(num(r, "latitude", -90, 90, 0));
            f.add(num(r, "longitude", -180, 180, 0));
            f.add(num(r, "stars", 1, 5, 0.5));
            f.add(num(r, "review_count", 0, Double.MAX_VALUE, 1));
            f.add(num(r, "is_open", 0, 1, 1));
            f.add(cats);
            count("businesses_read");
            context.write(new Text(id), new Text(String.join("\t", f)));
        }
    }

    public static class BusinessCleanReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            String best = null;
            long bestCount = Long.MIN_VALUE;
            int copies = 0;
            for (Text v : values) {
                String row = v.toString();                     // copy: Hadoop reuses the Text object
                copies++;
                String rc = row.split("\t", -1)[7];             // review_count
                long n = rc.equals(NULL) ? -1 : Long.parseLong(rc);
                if (best == null || n > bestCount || (n == bestCount && row.compareTo(best) < 0)) {
                    best = row;
                    bestCount = n;
                }
            }
            if (copies > 1) ctx.getCounter(YelpRecords.COUNTER_GROUP, "duplicate_business_ids").increment(copies - 1);
            ctx.getCounter(YelpRecords.COUNTER_GROUP, "businesses_out").increment(1);
            ctx.write(key, new Text(best));
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: yelp.BusinessCleanJob <business input> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "yelp-C2-clean-business");
        job.setJarByClass(BusinessCleanJob.class);
        job.setMapperClass(BusinessCleanMapper.class);
        job.setReducerClass(BusinessCleanReducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new BusinessCleanJob(), args));
    }
}
