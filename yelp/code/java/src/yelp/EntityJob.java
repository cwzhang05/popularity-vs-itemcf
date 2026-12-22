package yelp;

import java.io.IOException;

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
 * Job P2 - users, businesses, history lengths, and duplicates.
 *
 *   hadoop jar yelp-mr.jar yelp.EntityJob [-D yelp.format=raw|clean] [-D mapreduce.job.reduces=8] <input> <output>
 *
 * For every valid review the mapper emits  key \t reviews,positives  for
 *   U|user_id                     user activity and history length
 *   B|business_id                 business popularity
 *   E|user_id|business_id|ts      event key: same user, business, and second = the same event recorded twice
 *   P|user_id|business_id         a user reviewing the same business more than once (repeat interaction)
 *   R|review_id                   review_id uniqueness (raw input only)
 * Combiner (SumCombiner) adds the pairs and keeps the format. The reducer writes U and B rows, writes only duplicated
 * E/P/R keys, and records totals and histograms as counters (summed over all reducers by the framework):
 *   users_total, users_pos_0/_1/_2_4/_5_9/_10_plus, businesses_total, businesses_n_1_4/_5_19/_20_99/_100_plus,
 *   duplicate_events, duplicate_event_rows, repeat_pairs, duplicate_review_ids.
 */
public class EntityJob extends Configured implements Tool {

    public static class EntityMapper extends Mapper<LongWritable, Text, Text, Text> {
        private boolean cleanFormat;
        private final Text outKey = new Text();
        private final Text outValue = new Text();

        @Override
        protected void setup(Context ctx) {
            cleanFormat = "clean".equals(ctx.getConfiguration().get("yelp.format", "raw"));
        }

        private void emit(Context ctx, String key, String value) throws IOException, InterruptedException {
            outKey.set(key);
            outValue.set(value);
            ctx.write(outKey, outValue);
        }

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            String user, business, reviewId = null;
            long ts;
            int pos;
            try {
                if (cleanFormat) {
                    String[] f = YelpRecords.clean(line);
                    user = f[0];
                    business = f[1];
                    ts = Long.parseLong(f[2]);
                    pos = 1;
                } else {
                    YelpRecords.Review r = YelpRecords.review(YelpRecords.json(line));
                    user = r.user;
                    business = r.business;
                    ts = r.ts;
                    reviewId = r.reviewId;
                    pos = r.positive() ? 1 : 0;
                }
            } catch (YelpRecords.BadRecord e) {
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "invalid_" + e.getMessage()).increment(1);
                return;
            }
            String v = "1," + pos;
            emit(ctx, "U|" + user, v);
            emit(ctx, "B|" + business, v);
            emit(ctx, "E|" + user + "|" + business + "|" + ts, v);
            emit(ctx, "P|" + user + "|" + business, v);
            if (reviewId != null) emit(ctx, "R|" + reviewId, v);
        }
    }

    /** Adds "reviews,positives" pairs; output format equals input format, so it is a valid combiner. */
    public static class SumCombiner extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            long[] np = sum(values);
            ctx.write(key, new Text(np[0] + "," + np[1]));
        }
    }

    static long[] sum(Iterable<Text> values) {
        long n = 0, p = 0;
        for (Text v : values) {
            String s = v.toString();
            int comma = s.indexOf(',');
            n += Long.parseLong(s.substring(0, comma));
            p += Long.parseLong(s.substring(comma + 1));
        }
        return new long[] {n, p};
    }

    public static class EntityReducer extends Reducer<Text, Text, Text, Text> {
        private void count(Context ctx, String name, long amount) {
            ctx.getCounter(YelpRecords.COUNTER_GROUP, name).increment(amount);
        }

        private static String userBin(long p) {
            if (p == 0) return "0";
            if (p == 1) return "1";
            if (p <= 4) return "2_4";
            if (p <= 9) return "5_9";
            return "10_plus";
        }

        private static String businessBin(long n) {
            if (n <= 4) return "1_4";
            if (n <= 19) return "5_19";
            if (n <= 99) return "20_99";
            return "100_plus";
        }

        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            long[] np = sum(values);
            long n = np[0], p = np[1];
            String k = key.toString();
            String kind = k.substring(0, 1), ident = k.substring(2);
            switch (kind) {
                case "U":
                    count(ctx, "users_total", 1);
                    count(ctx, "users_pos_" + userBin(p), 1);
                    ctx.write(new Text("U"), new Text(ident + "\t" + n + "\t" + p));
                    break;
                case "B":
                    count(ctx, "businesses_total", 1);
                    count(ctx, "businesses_n_" + businessBin(n), 1);
                    ctx.write(new Text("B"), new Text(ident + "\t" + n + "\t" + p));
                    break;
                default:                                          // E, P, R: keep only duplicated keys
                    if (n < 2) return;
                    if (kind.equals("E")) {
                        count(ctx, "duplicate_events", 1);
                        count(ctx, "duplicate_event_rows", n - 1);
                    } else if (kind.equals("P")) {
                        count(ctx, "repeat_pairs", 1);
                    } else {
                        count(ctx, "duplicate_review_ids", 1);
                    }
                    ctx.write(new Text(kind), new Text(ident + "\t" + n + "\t" + p));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: yelp.EntityJob [-D yelp.format=raw|clean] <input> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "yelp-P2-entities-" + getConf().get("yelp.format", "raw"));
        job.setJarByClass(EntityJob.class);
        job.setMapperClass(EntityMapper.class);
        job.setCombinerClass(SumCombiner.class);
        job.setReducerClass(EntityReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new EntityJob(), args));
    }
}
