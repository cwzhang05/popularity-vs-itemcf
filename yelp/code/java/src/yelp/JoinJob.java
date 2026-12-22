package yelp;

import java.io.IOException;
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
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job P3 - referential integrity between reviews and businesses (reduce-side join).
 *
 *   hadoop jar yelp-mr.jar yelp.JoinJob <review input> <business input> <output>
 *
 * MultipleInputs: ReviewMapper emits  business_id \t R<positive 0/1>;
 *                 BusinessMapper emits business_id \t B<state> \t <city> \t <is_open> \t <stated review_count>.
 * No combiner: a combiner would see only one side of the join. One reducer, so per-state totals are exact.
 * Output: B rows (business_id, state, city, is_open, stated_review_count, observed_reviews, observed_positives),
 *         O rows (orphan reviews: business_id not in business.json), and S rows (per state, written in cleanup()).
 * Counters: businesses_joined, businesses_without_reviews, orphan_business_ids, orphan_reviews,
 *           review_count_mismatch, positive_reviews_closed_business.
 */
public class JoinJob extends Configured implements Tool {

    public static class ReviewMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            try {
                YelpRecords.Review r = YelpRecords.review(YelpRecords.json(line));
                ctx.write(new Text(r.business), new Text("R" + (r.positive() ? 1 : 0)));
            } catch (YelpRecords.BadRecord e) {
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "join_invalid_review_" + e.getMessage()).increment(1);
            }
        }
    }

    public static class BusinessMapper extends Mapper<LongWritable, Text, Text, Text> {
        private static String field(Map<String, Object> b, String name) {
            Object v = b.get(name);
            return v == null ? "" : v.toString().replace('\t', ' ').trim();
        }

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            try {
                Map<String, Object> b = YelpRecords.json(line);
                String id = YelpRecords.id(b.get("business_id"), "missing_business_id");
                ctx.write(new Text(id), new Text("B" + field(b, "state") + "\t" + field(b, "city") + "\t"
                        + field(b, "is_open") + "\t" + field(b, "review_count")));
            } catch (YelpRecords.BadRecord e) {
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "join_invalid_business_" + e.getMessage()).increment(1);
            }
        }
    }

    public static class JoinReducer extends Reducer<Text, Text, Text, Text> {
        private final Map<String, long[]> states = new TreeMap<>();     // state -> {businesses, reviews, positives}

        private void count(Context ctx, String name, long amount) {
            ctx.getCounter(YelpRecords.COUNTER_GROUP, name).increment(amount);
        }

        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            String business = null;                        // "state \t city \t is_open \t review_count"
            long reviews = 0, positives = 0;
            for (Text v : values) {
                String s = v.toString();                   // copy the string: Hadoop reuses the Text object
                if (s.charAt(0) == 'B') {
                    business = s.substring(1);
                } else {
                    reviews++;
                    positives += s.charAt(1) - '0';
                }
            }
            if (business == null) {
                count(ctx, "orphan_business_ids", 1);
                count(ctx, "orphan_reviews", reviews);
                ctx.write(new Text("O"), new Text(key + "\t" + reviews + "\t" + positives));
                return;
            }
            String[] f = business.split("\t", -1);         // state, city, is_open, stated review_count
            count(ctx, "businesses_joined", 1);
            if (reviews == 0) count(ctx, "businesses_without_reviews", 1);
            try {
                if (!f[3].isEmpty() && Long.parseLong(f[3]) != reviews) count(ctx, "review_count_mismatch", 1);
            } catch (NumberFormatException e) {
                count(ctx, "review_count_unreadable", 1);    // count it instead of failing the whole job
            }
            if (f[2].equals("0")) count(ctx, "positive_reviews_closed_business", positives);
            String state = f[0].isEmpty() ? "?" : f[0];
            long[] t = states.get(state);
            if (t == null) {
                t = new long[3];
                states.put(state, t);
            }
            t[0]++;
            t[1] += reviews;
            t[2] += positives;
            ctx.write(new Text("B"), new Text(key + "\t" + business + "\t" + reviews + "\t" + positives));
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Map.Entry<String, long[]> e : states.entrySet()) {
                long[] t = e.getValue();
                ctx.write(new Text("S"), new Text(e.getKey() + "\t" + t[0] + "\t" + t[1] + "\t" + t[2]));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: yelp.JoinJob <review input> <business input> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "yelp-P3-join");
        job.setJarByClass(JoinJob.class);
        MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, ReviewMapper.class);
        MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, BusinessMapper.class);
        job.setReducerClass(JoinReducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileOutputFormat.setOutputPath(job, new Path(args[2]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new JoinJob(), args));
    }
}
