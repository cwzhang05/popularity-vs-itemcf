package yelp;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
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
 * Job C - cleaning and standardization (team specification, step 2).
 *
 *   hadoop jar yelp-mr.jar yelp.CleanJob [-D mapreduce.job.reduces=8] <review input> <output>
 *
 * Mapper: parses each review, drops invalid records and non-positive reviews (1-3 stars), and emits
 *         event_key = user_id|business_id|timestamp -> 1.
 * Combiner: adds the copies of each event (same types in and out).
 * Reducer: keeps one record per event key and writes  user_id \t business_id \t timestamp.
 *          Reviews of the same business by the same user at different times have different event keys,
 *          so these valid repeat interactions are preserved.
 * Counters: invalid_<reason>, dropped_non_positive, kept_positive, events_out, duplicate_events_removed.
 */
public class CleanJob extends Configured implements Tool {

    public static class CleanMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text eventKey = new Text();

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            YelpRecords.Review r;
            try {
                r = YelpRecords.review(YelpRecords.json(line));
            } catch (YelpRecords.BadRecord e) {
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "invalid_" + e.getMessage()).increment(1);
                return;
            }
            if (!r.positive()) {
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "dropped_non_positive").increment(1);
                return;
            }
            ctx.getCounter(YelpRecords.COUNTER_GROUP, "kept_positive").increment(1);
            eventKey.set(r.user + "|" + r.business + "|" + r.ts);
            ctx.write(eventKey, ONE);
        }
    }

    /** Adds the copies of an event; input and output types are the same, so it is a valid combiner. */
    public static class CopySumCombiner extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context ctx) throws IOException, InterruptedException {
            int copies = 0;
            for (IntWritable v : values) copies += v.get();
            ctx.write(key, new IntWritable(copies));
        }
    }

    public static class CleanReducer extends Reducer<Text, IntWritable, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context ctx) throws IOException, InterruptedException {
            int copies = 0;
            for (IntWritable v : values) copies += v.get();
            String[] f = key.toString().split("\\|");        // user_id, business_id, timestamp
            ctx.write(new Text(f[0]), new Text(f[1] + "\t" + f[2]));
            ctx.getCounter(YelpRecords.COUNTER_GROUP, "events_out").increment(1);
            if (copies > 1) ctx.getCounter(YelpRecords.COUNTER_GROUP, "duplicate_events_removed").increment(copies - 1);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: yelp.CleanJob <review input> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "yelp-C-clean");
        job.setJarByClass(CleanJob.class);
        job.setMapperClass(CleanMapper.class);
        job.setCombinerClass(CopySumCombiner.class);
        job.setReducerClass(CleanReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new CleanJob(), args));
    }
}
