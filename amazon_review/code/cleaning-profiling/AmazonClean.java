import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class AmazonClean {

    public enum CleanCounters {
        TOTAL_INPUT,
        FILTERED_OUT_RATING_LT4,
        INVALID_OR_MISSING,
        UNIQUE_CLEAN_RECORDS,
        DUPLICATE_EVENTS_REMOVED
    }

    public static class CleanMapper extends Mapper<LongWritable, Text, Text, NullWritable> {
        private static final ObjectMapper MAPPER = new ObjectMapper();
        private final Text eventKey = new Text();

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            context.getCounter(CleanCounters.TOTAL_INPUT).increment(1);

            try {
                JsonNode node = MAPPER.readTree(line);

                JsonNode userNode = node.get("user_id");
                JsonNode itemNode = node.hasNonNull("parent_asin") ? node.get("parent_asin") : node.get("asin");
                JsonNode ratingNode = node.get("rating");
                JsonNode tsNode = node.get("timestamp");

                if (userNode == null || userNode.isNull() ||
                    itemNode == null || itemNode.isNull() ||
                    ratingNode == null || ratingNode.isNull() ||
                    tsNode == null || tsNode.isNull()) {
                    context.getCounter(CleanCounters.INVALID_OR_MISSING).increment(1);
                    return;
                }

                String userId = userNode.asText().trim();
                String itemId = itemNode.asText().trim();
                if (userId.isEmpty() || itemId.isEmpty()) {
                    context.getCounter(CleanCounters.INVALID_OR_MISSING).increment(1);
                    return;
                }

                double rating = ratingNode.asDouble();
                long ts = tsNode.asLong();

                if (rating >= 4.0) {
                    eventKey.set(userId + "\t" + itemId + "\t" + ts);
                    context.write(eventKey, NullWritable.get());
                } else {
                    context.getCounter(CleanCounters.FILTERED_OUT_RATING_LT4).increment(1);
                }

            } catch (Exception e) {
                context.getCounter(CleanCounters.INVALID_OR_MISSING).increment(1);
            }
        }
    }

    public static class CleanReducer extends Reducer<Text, NullWritable, Text, NullWritable> {
        @Override
        public void reduce(Text key, Iterable<NullWritable> values, Context context)
                throws IOException, InterruptedException {
            long count = 0;
            for (NullWritable ignored : values) {
                count++;
            }
            context.write(key, NullWritable.get());
            context.getCounter(CleanCounters.UNIQUE_CLEAN_RECORDS).increment(1);
            if (count > 1) {
                context.getCounter(CleanCounters.DUPLICATE_EVENTS_REMOVED).increment(count - 1);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: AmazonClean <input path> <output path>");
            System.exit(-1);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Amazon Reviews 2023 Cleaning (JSON)");
        job.setJarByClass(AmazonClean.class);

        job.setMapperClass(CleanMapper.class);
        job.setCombinerClass(CleanReducer.class);
        job.setReducerClass(CleanReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
