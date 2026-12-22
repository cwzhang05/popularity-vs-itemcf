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
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job C3 - cleaning of the tips: one (user, business, time) row per tip, the same format as the cleaned reviews.
 *
 *   hadoop jar yelp-mr.jar yelp.TipCleanJob <tip input> <output>
 *
 * A tip is a short text a user leaves about a business. It has no star rating, so it is a weaker signal than a
 * 4-5 star review; the experiment uses it only as extra history (see rec.EvaluateJob, method itemcf_tips).
 * Mapper: drops malformed JSON, missing or bad user/business IDs, missing, impossible, or out-of-range dates
 * (counters invalid_tip_<reason>), and emits user|business|time -> 1. The text is not carried forward.
 * Combiner and reducer: the same classes as job C (CleanJob): duplicate copies of a tip are counted and removed,
 * tips about the same business at different times are kept. Output: user_id \t business_id \t timestamp.
 */
public class TipCleanJob extends Configured implements Tool {

    public static class TipMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text eventKey = new Text();

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            String user, business;
            long ts;
            try {
                Map<String, Object> r = YelpRecords.json(line);
                user = YelpRecords.id(r.get("user_id"), "missing_user_id");
                business = YelpRecords.id(r.get("business_id"), "missing_business_id");
                ts = YelpRecords.epoch(r.get("date"));
            } catch (YelpRecords.BadRecord e) {
                ctx.getCounter(YelpRecords.COUNTER_GROUP, "invalid_tip_" + e.getMessage()).increment(1);
                return;
            }
            ctx.getCounter(YelpRecords.COUNTER_GROUP, "tips_kept").increment(1);
            eventKey.set(user + "|" + business + "|" + ts);
            ctx.write(eventKey, ONE);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: yelp.TipCleanJob <tip input> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "yelp-C3-clean-tips");
        job.setJarByClass(TipCleanJob.class);
        job.setMapperClass(TipMapper.class);
        job.setCombinerClass(CleanJob.CopySumCombiner.class);
        job.setReducerClass(CleanJob.CleanReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new TipCleanJob(), args));
    }
}
