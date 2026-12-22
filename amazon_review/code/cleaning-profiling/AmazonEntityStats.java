import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class AmazonEntityStats {

    public enum StatsCounters {
        UNIQUE_USERS,
        UNIQUE_ITEMS,
        USERS_WITH_GE_10_INTERACTIONS,
        MAX_USER_HISTORY_LENGTH,
        TOTAL_USER_INTERACTIONS
    }

    public static class StatsMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final ObjectMapper MAPPER = new ObjectMapper();
        private final Text outKey = new Text();
        private final LongWritable one = new LongWritable(1L);

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String userId = null;
            String itemId = null;

            if (line.startsWith("{")) {
                try {
                    JsonNode node = MAPPER.readTree(line);
                    JsonNode userNode = node.get("user_id");
                    JsonNode itemNode = node.hasNonNull("parent_asin") ? node.get("parent_asin") : node.get("asin");

                    if (userNode != null && !userNode.isNull()) {
                        userId = userNode.asText().trim();
                    }
                    if (itemNode != null && !itemNode.isNull()) {
                        itemId = itemNode.asText().trim();
                    }
                } catch (Exception e) {
                    return;
                }
            } else {
                String[] parts = line.split("\t");
                if (parts.length >= 2) {
                    userId = parts[0].trim();
                    itemId = parts[1].trim();
                }
            }

            if (userId != null && !userId.isEmpty()) {
                outKey.set("U\t" + userId);
                context.write(outKey, one);
            }
            if (itemId != null && !itemId.isEmpty()) {
                outKey.set("I\t" + itemId);
                context.write(outKey, one);
            }
        }
    }

    public static class StatsReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        private long uniqueUsers = 0L;
        private long uniqueItems = 0L;
        private long usersGe10 = 0L;
        private long maxUserHistory = 0L;
        private long totalInteractions = 0L;

        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long sum = 0L;
            for (LongWritable v : values) {
                sum += v.get();
            }

            String k = key.toString();
            if (k.startsWith("U\t")) {
                uniqueUsers++;
                totalInteractions += sum;
                if (sum >= 10) {
                    usersGe10++;
                }
                if (sum > maxUserHistory) {
                    maxUserHistory = sum;
                }
            } else if (k.startsWith("I\t")) {
                uniqueItems++;
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            context.getCounter(StatsCounters.UNIQUE_USERS).increment(uniqueUsers);
            context.getCounter(StatsCounters.UNIQUE_ITEMS).increment(uniqueItems);
            context.getCounter(StatsCounters.USERS_WITH_GE_10_INTERACTIONS).increment(usersGe10);
            context.getCounter(StatsCounters.TOTAL_USER_INTERACTIONS).increment(totalInteractions);

            long currentMax = context.getCounter(StatsCounters.MAX_USER_HISTORY_LENGTH).getValue();
            if (maxUserHistory > currentMax) {
                context.getCounter(StatsCounters.MAX_USER_HISTORY_LENGTH)
                       .increment(maxUserHistory - currentMax);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: AmazonEntityStats <input path> <output path>");
            System.exit(-1);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Amazon Entity & History Stats (JSON)");
        job.setJarByClass(AmazonEntityStats.class);

        job.setMapperClass(StatsMapper.class);
        job.setReducerClass(StatsReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
