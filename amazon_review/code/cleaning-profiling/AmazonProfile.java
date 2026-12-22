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

public class AmazonProfile {

    public static class ProfileMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final ObjectMapper MAPPER = new ObjectMapper();
        private final Text outKey = new Text();
        private final LongWritable outVal = new LongWritable(1L);

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            outKey.set("total_records");
            context.write(outKey, outVal);

            if (!line.startsWith("{")) {
                String[] parts = line.split("\t");
                if (parts.length >= 3) {
                    try {
                        long ts = Long.parseLong(parts[2]);
                        outKey.set("valid_records");
                        context.write(outKey, outVal);
                        outKey.set("min_ts");
                        context.write(outKey, new LongWritable(ts));
                        outKey.set("max_ts");
                        context.write(outKey, new LongWritable(ts));
                    } catch (NumberFormatException e) {
                        outKey.set("parse_errors");
                        context.write(outKey, outVal);
                    }
                }
                return;
            }

            try {
                JsonNode node = MAPPER.readTree(line);

                JsonNode userNode = node.get("user_id");
                JsonNode itemNode = node.hasNonNull("parent_asin") ? node.get("parent_asin") : node.get("asin");
                JsonNode ratingNode = node.get("rating");
                JsonNode tsNode = node.get("timestamp");

                if (userNode == null || userNode.isNull() || userNode.asText().isEmpty() ||
                    itemNode == null || itemNode.isNull() || itemNode.asText().isEmpty() ||
                    ratingNode == null || ratingNode.isNull() ||
                    tsNode == null || tsNode.isNull()) {
                    outKey.set("missing_or_invalid_records");
                    context.write(outKey, outVal);
                    return;
                }

                double rating = ratingNode.asDouble();
                long ts = tsNode.asLong();

                outKey.set("valid_records");
                context.write(outKey, outVal);

                if (rating >= 4.0) {
                    outKey.set("positive_records_ge4");
                } else {
                    outKey.set("negative_records_lt4");
                }
                context.write(outKey, outVal);

                outKey.set("min_ts");
                context.write(outKey, new LongWritable(ts));

                outKey.set("max_ts");
                context.write(outKey, new LongWritable(ts));

            } catch (Exception e) {
                outKey.set("parse_errors");
                context.write(outKey, outVal);
            }
        }
    }

    public static class ProfileReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            String k = key.toString();
            if ("min_ts".equals(k)) {
                long min = Long.MAX_VALUE;
                for (LongWritable v : values) {
                    if (v.get() < min) min = v.get();
                }
                context.write(key, new LongWritable(min));
            } else if ("max_ts".equals(k)) {
                long max = Long.MIN_VALUE;
                for (LongWritable v : values) {
                    if (v.get() > max) max = v.get();
                }
                context.write(key, new LongWritable(max));
            } else {
                long sum = 0L;
                for (LongWritable v : values) {
                    sum += v.get();
                }
                context.write(key, new LongWritable(sum));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: AmazonProfile <input path> <output path>");
            System.exit(-1);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Amazon Reviews 2023 Profiling (JSON)");
        job.setJarByClass(AmazonProfile.class);

        job.setMapperClass(ProfileMapper.class);
        job.setCombinerClass(ProfileReducer.class);
        job.setReducerClass(ProfileReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
