package yelp;

import java.io.IOException;
import java.util.Map;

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
 * Job C4 - cleaning of the check-ins: one (business, time) row per check-in.
 *
 *   hadoop jar yelp-mr.jar yelp.CheckinCleanJob <checkin input> <output>
 *
 * The raw file has one record per business whose "date" field lists all its check-in times in one string,
 * separated by commas. Check-ins carry no user ID, so they describe businesses (foot traffic), not users; the
 * experiment uses them for a check-in popularity baseline (rec.PopularityJob, method pop_checkin).
 * Mapper: drops malformed JSON and missing or bad business IDs (counters invalid_checkin_<reason>), splits the times,
 * drops impossible or out-of-range times (bad_checkin_times), and emits business|time -> 1 for each check-in.
 * Combiner: adds the copies (CleanJob.CopySumCombiner). Reducer: writes each (business, time) once, counting
 * duplicate copies. Output: business_id \t timestamp.
 */
public class CheckinCleanJob extends Configured implements Tool {

    public static class CheckinMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text eventKey = new Text();

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            String business;
            Object times;
            try {
                Map<String, Object> r = YelpRecords.json(line);
                business = YelpRecords.id(r.get("business_id"), "missing_business_id");
                times = r.get("date");
                if (YelpRecords.blank(times)) throw new YelpRecords.BadRecord("missing_date");
            } catch (YelpRecords.BadRecord e) {
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "invalid_checkin_" + e.getMessage()).increment(1);
                return;
            }
            ctx.getCounter(YelpRecords.COUNTER_GROUP, "checkin_businesses").increment(1);
            for (String t : times.toString().split(",")) {
                if (t.trim().isEmpty()) continue;
                long ts;
                try {
                    ts = YelpRecords.epoch(t);
                } catch (YelpRecords.BadRecord e) {
                    ctx.getCounter(YelpRecords.COUNTER_GROUP, "bad_checkin_times").increment(1);
                    continue;
                }
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "checkins_kept").increment(1);
                eventKey.set(business + "|" + ts);
                ctx.write(eventKey, ONE);
            }
        }
    }

    public static class CheckinReducer extends Reducer<Text, IntWritable, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context ctx) throws IOException, InterruptedException {
            int copies = 0;
            for (IntWritable v : values) copies += v.get();
            String[] f = key.toString().split("\\|");               // business_id, timestamp
            ctx.write(new Text(f[0]), new Text(f[1]));
            ctx.getCounter(YelpRecords.COUNTER_GROUP, "checkins_out").increment(1);
            if (copies > 1) ctx.getCounter(YelpRecords.COUNTER_GROUP, "duplicate_checkins_removed").increment(copies - 1);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: yelp.CheckinCleanJob <checkin input> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "yelp-C4-clean-checkins");
        job.setJarByClass(CheckinCleanJob.class);
        job.setMapperClass(CheckinMapper.class);
        job.setCombinerClass(CleanJob.CopySumCombiner.class);
        job.setReducerClass(CheckinReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new CheckinCleanJob(), args));
    }
}
