package yelp;

import java.io.IOException;
import java.util.HashMap;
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
 * Job P1 - field-level profile of the Yelp reviews.
 *
 *   hadoop jar yelp-mr.jar yelp.ProfileJob [-D yelp.format=raw|clean] <input> <output>
 *
 * Output line:  statistic \t count,sum,min,max   (min/max empty unless the statistic tracks a range)
 *   rows, valid, invalid:<reason>, missing:<field>, empty_text, positive, non_positive, stars=<1..5>, year=<YYYY>,
 *   textlen_by_stars=<s> (sum = total characters, so average = sum / count), votes_useful/_funny/_cool (sum = votes),
 *   timestamp (min/max = first and last review time).
 * Mapper: in-mapper combining (statistics kept in a HashMap and emitted once in cleanup()).
 * Combiner = reducer: count and sum add, min and max take the extreme (associative, commutative, same format).
 */
public class ProfileJob extends Configured implements Tool {

    public static class ProfileMapper extends Mapper<LongWritable, Text, Text, Text> {
        // statistic -> {count, sum, min, max, hasRange}
        private final Map<String, long[]> stats = new HashMap<>();
        private boolean cleanFormat;

        @Override
        protected void setup(Context ctx) {
            cleanFormat = "clean".equals(ctx.getConfiguration().get("yelp.format", "raw"));
        }

        private void add(String key, long value, boolean trackRange) {
            long[] s = stats.get(key);
            if (s == null) {
                s = new long[] {0, 0, Long.MAX_VALUE, Long.MIN_VALUE, 0};
                stats.put(key, s);
            }
            s[0] += 1;
            s[1] += value;
            if (trackRange) {
                s[2] = Math.min(s[2], value);
                s[3] = Math.max(s[3], value);
                s[4] = 1;
            }
        }

        private void add(String key) {
            add(key, 0, false);
        }

        @Override
        public void map(LongWritable key, Text value, Context ctx) {
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            add("rows");
            try {
                if (cleanFormat) {
                    long ts = Long.parseLong(YelpRecords.clean(line)[2]);
                    add("valid");
                    add("positive");
                    add("year=" + YelpRecords.year(ts));
                    add("timestamp", ts, true);
                    return;
                }
                Map<String, Object> r = YelpRecords.json(line);
                for (String field : new String[] {"review_id", "user_id", "business_id", "stars", "date", "text"}) {
                    if (YelpRecords.blank(r.get(field))) add("missing:" + field);
                }
                YelpRecords.Review rev = YelpRecords.review(r);
                add("valid");
                add(rev.positive() ? "positive" : "non_positive");
                add("stars=" + rev.stars);
                add("year=" + YelpRecords.year(rev.ts));
                add("timestamp", rev.ts, true);
                Object text = r.get("text");
                String t = text == null ? "" : text.toString();
                if (t.trim().isEmpty()) add("empty_text");
                add("textlen_by_stars=" + rev.stars, t.codePointCount(0, t.length()), true);
                for (String v : new String[] {"useful", "funny", "cool"}) {
                    try {
                        add("votes_" + v, YelpRecords.votes(r.get(v)), true);
                    } catch (NumberFormatException e) {
                        add("invalid_votes_" + v);
                    }
                }
            } catch (YelpRecords.BadRecord e) {
                add("invalid:" + e.getMessage());
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "invalid_" + e.getMessage()).increment(1);
            }
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Map.Entry<String, long[]> e : stats.entrySet()) {
                long[] s = e.getValue();
                String range = s[4] == 1 ? s[2] + "," + s[3] : ",";
                ctx.write(new Text(e.getKey()), new Text(s[0] + "," + s[1] + "," + range));
            }
        }
    }

    /** Reducer and combiner: input and output are both "count,sum,min,max". */
    public static class StatReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            long count = 0, sum = 0, min = Long.MAX_VALUE, max = Long.MIN_VALUE;
            boolean range = false;
            for (Text v : values) {
                String[] p = v.toString().split(",", -1);
                count += Long.parseLong(p[0]);
                sum += Long.parseLong(p[1]);
                if (!p[2].isEmpty()) {
                    range = true;
                    min = Math.min(min, Long.parseLong(p[2]));
                    max = Math.max(max, Long.parseLong(p[3]));
                }
            }
            ctx.write(key, new Text(count + "," + sum + "," + (range ? min + "," + max : ",")));
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: yelp.ProfileJob [-D yelp.format=raw|clean] <input> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "yelp-P1-profile-" + getConf().get("yelp.format", "raw"));
        job.setJarByClass(ProfileJob.class);
        job.setMapperClass(ProfileMapper.class);
        job.setCombinerClass(StatReducer.class);
        job.setReducerClass(StatReducer.class);
        job.setNumReduceTasks(1);                                  // one small, sorted output file
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new ProfileJob(), args));
    }
}
