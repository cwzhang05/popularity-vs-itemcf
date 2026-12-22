import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class MovieLensProfiling {

    public enum ProfileCounters {
        TOTAL_RECORDS,
        INVALID_RECORDS,
        MISSING_FIELDS,
        INVALID_FIELD_COUNT,
        INVALID_USER_ID,
        INVALID_MOVIE_ID,
        INVALID_RATING,
        INVALID_TIMESTAMP,
        DISTINCT_USERS,
        DISTINCT_MOVIES
    }

    // Mapper
    public static class ProfileMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        private final Text outKey = new Text();
        private final Text outValue = new Text();

        // Mapper-local global statistics
        private long validCount = 0;
        private long positiveCount = 0;

        private double ratingSum = 0;
        private double minRating = Double.MAX_VALUE;
        private double maxRating = Double.NEGATIVE_INFINITY;

        private long minTimestamp = Long.MAX_VALUE;
        private long maxTimestamp = Long.MIN_VALUE;

        // Local aggregation for rating and year
        private Map<String, Long> ratingCounts;
        private Map<String, Long> yearCounts;

        private static final DateTimeFormatter YEAR_FORMAT =
            DateTimeFormatter.ofPattern("yyyy")
                .withZone(ZoneOffset.UTC);

        @Override
        protected void setup(Context context) {

            ratingCounts = new HashMap<>();
            yearCounts = new HashMap<>();
        }

        @Override
        protected void map(
                LongWritable key,
                Text value,
                Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            if (line.startsWith("userId,")) {
                return;
            }

            context.getCounter(
                ProfileCounters.TOTAL_RECORDS
            ).increment(1);

            String[] fields = line.split(",", -1);

            if (fields.length != 4) {

                context.getCounter(
                    ProfileCounters.INVALID_FIELD_COUNT
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Check missing fields
            boolean missing = false;

            for (String field : fields) {
                if (field.trim().isEmpty()) {
                    missing = true;
                    break;
                }
            }

            if (missing) {

                context.getCounter(
                    ProfileCounters.MISSING_FIELDS
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            int userId;
            int movieId;
            double rating;
            long timestamp;

            try {
                userId = Integer.parseInt(fields[0].trim());
            } catch (NumberFormatException e) {

                context.getCounter(
                    ProfileCounters.INVALID_USER_ID
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            try {
                movieId = Integer.parseInt(fields[1].trim());
            } catch (NumberFormatException e) {

                context.getCounter(
                    ProfileCounters.INVALID_MOVIE_ID
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            try {
                rating = Double.parseDouble(fields[2].trim());
            } catch (NumberFormatException e) {

                context.getCounter(
                    ProfileCounters.INVALID_RATING
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            try {
                timestamp = Long.parseLong(fields[3].trim());
            } catch (NumberFormatException e) {

                context.getCounter(
                    ProfileCounters.INVALID_TIMESTAMP
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Validate fields
            if (userId <= 0) {

                context.getCounter(
                    ProfileCounters.INVALID_USER_ID
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            if (movieId <= 0) {

                context.getCounter(
                    ProfileCounters.INVALID_MOVIE_ID
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            if (!Double.isFinite(rating)
                    || rating < 0.5
                    || rating > 5.0
                    || Math.abs(rating * 2
                    - Math.round(rating * 2)) > 0.000001) {

                context.getCounter(
                    ProfileCounters.INVALID_RATING
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            if (timestamp < 0) {

                context.getCounter(
                    ProfileCounters.INVALID_TIMESTAMP
                ).increment(1);

                context.getCounter(
                    ProfileCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Valid record
            validCount++;

            boolean positive = rating >= 4.0;

            if (positive) {
                positiveCount++;
            }

            ratingSum += rating;

            minRating = Math.min(minRating, rating);
            maxRating = Math.max(maxRating, rating);

            minTimestamp = Math.min(
                minTimestamp, timestamp
            );

            maxTimestamp = Math.max(
                maxTimestamp, timestamp
            );

            // User statistics
            outKey.set("USER|" + userId);
            outValue.set("1," + (positive ? 1 : 0));
            context.write(outKey, outValue);

            // Movie statistics
            outKey.set("MOVIE|" + movieId);
            outValue.set("1," + (positive ? 1 : 0));
            context.write(outKey, outValue);

            // Event key for duplicate detection
            outKey.set(
                "EVENT|" + userId + "|" +
                movieId + "|" + timestamp
            );

            outValue.set("1");
            context.write(outKey, outValue);

            // Local rating distribution
            String ratingKey = String.valueOf(rating);

            ratingCounts.put(
                ratingKey,
                ratingCounts.getOrDefault(ratingKey, 0L) + 1
            );

            // Local yearly distribution
            String year = YEAR_FORMAT.format(
                Instant.ofEpochSecond(timestamp)
            );

            yearCounts.put(
                year,
                yearCounts.getOrDefault(year, 0L) + 1
            );
        }

        // Mapper cleanup: emit local aggregates
        @Override
        protected void cleanup(Context context)
                throws IOException, InterruptedException {

            // Global partial statistics
            if (validCount > 0) {

                outKey.set("GLOBAL");

                outValue.set(
                    validCount + "," +
                    positiveCount + "," +
                    ratingSum + "," +
                    minRating + "," +
                    maxRating + "," +
                    minTimestamp + "," +
                    maxTimestamp
                );

                context.write(outKey, outValue);
            }

            // Rating distribution partial statistics
            for (Map.Entry<String, Long> entry
                    : ratingCounts.entrySet()) {

                outKey.set("RATING|" + entry.getKey());
                outValue.set(String.valueOf(entry.getValue()));

                context.write(outKey, outValue);
            }

            // Yearly distribution partial statistics
            for (Map.Entry<String, Long> entry
                    : yearCounts.entrySet()) {

                outKey.set("YEAR|" + entry.getKey());
                outValue.set(String.valueOf(entry.getValue()));

                context.write(outKey, outValue);
            }
        }
    }

    // Combiner
    public static class ProfileCombiner
            extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(
                Text key,
                Iterable<Text> values,
                Context context)
                throws IOException, InterruptedException {

            String category = key.toString();

            // Sum user/movie counts and positive counts
            if (category.startsWith("USER|")
                    || category.startsWith("MOVIE|")) {

                long total = 0;
                long positive = 0;

                for (Text value : values) {

                    String[] parts = value.toString().split(",");

                    total += Long.parseLong(parts[0]);
                    positive += Long.parseLong(parts[1]);
                }

                context.write(
                    key,
                    new Text(total + "," + positive)
                );
            }

            // Sum event occurrences
            else if (category.startsWith("EVENT|")) {

                long count = 0;

                for (Text value : values) {
                    count += Long.parseLong(value.toString());
                }

                context.write(
                    key,
                    new Text(String.valueOf(count))
                );
            }

            // Sum rating and year partial counts
            else if (category.startsWith("RATING|")
                    || category.startsWith("YEAR|")) {

                long count = 0;

                for (Text value : values) {
                    count += Long.parseLong(value.toString());
                }

                context.write(
                    key,
                    new Text(String.valueOf(count))
                );
            }

            // Combine GLOBAL partial statistics
            else if (category.equals("GLOBAL")) {

                long count = 0;
                long positive = 0;

                double sum = 0;
                double min = Double.MAX_VALUE;
                double max = Double.NEGATIVE_INFINITY;

                long minTime = Long.MAX_VALUE;
                long maxTime = Long.MIN_VALUE;

                for (Text value : values) {

                    String[] p = value.toString().split(",");

                    count += Long.parseLong(p[0]);
                    positive += Long.parseLong(p[1]);
                    sum += Double.parseDouble(p[2]);

                    min = Math.min(
                        min, Double.parseDouble(p[3])
                    );

                    max = Math.max(
                        max, Double.parseDouble(p[4])
                    );

                    minTime = Math.min(
                        minTime, Long.parseLong(p[5])
                    );

                    maxTime = Math.max(
                        maxTime, Long.parseLong(p[6])
                    );
                }

                context.write(
                    key,
                    new Text(
                        count + "," + positive + "," +
                        sum + "," + min + "," + max + "," +
                        minTime + "," + maxTime
                    )
                );
            }
        }
    }

    // Reducer
    public static class ProfileReducer
            extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(
                Text key,
                Iterable<Text> values,
                Context context)
                throws IOException, InterruptedException {

            String category = key.toString();

            // User statistics
            if (category.startsWith("USER|")) {

                long total = 0;
                long positive = 0;

                for (Text value : values) {

                    String[] p = value.toString().split(",");

                    total += Long.parseLong(p[0]);
                    positive += Long.parseLong(p[1]);
                }

                context.getCounter(
                    ProfileCounters.DISTINCT_USERS
                ).increment(1);

                context.write(
                    new Text("USER_STATS"),
                    new Text(
                        category.substring(5) + "," +
                        total + "," + positive
                    )
                );
            }

            // Movie statistics
            else if (category.startsWith("MOVIE|")) {

                long total = 0;
                long positive = 0;

                for (Text value : values) {

                    String[] p = value.toString().split(",");

                    total += Long.parseLong(p[0]);
                    positive += Long.parseLong(p[1]);
                }

                context.getCounter(
                    ProfileCounters.DISTINCT_MOVIES
                ).increment(1);

                context.write(
                    new Text("MOVIE_STATS"),
                    new Text(
                        category.substring(6) + "," +
                        total + "," + positive
                    )
                );
            }

            // Duplicate event statistics
            else if (category.startsWith("EVENT|")) {

                long count = 0;

                for (Text value : values) {
                    count += Long.parseLong(value.toString());
                }

                if (count > 1) {

                    context.write(
                        new Text("DUPLICATE_EVENT"),
                        new Text(
                            category.substring(6) + "," +
                            count + "," + (count - 1)
                        )
                    );
                }
            }

            // Rating distribution
            else if (category.startsWith("RATING|")) {

                long count = 0;

                for (Text value : values) {
                    count += Long.parseLong(value.toString());
                }

                context.write(
                    new Text("RATING"),
                    new Text(
                        category.substring(7) + "," + count
                    )
                );
            }

            // Yearly distribution
            else if (category.startsWith("YEAR|")) {

                long count = 0;

                for (Text value : values) {
                    count += Long.parseLong(value.toString());
                }

                context.write(
                    new Text("YEAR"),
                    new Text(
                        category.substring(5) + "," + count
                    )
                );
            }

            // Global statistics
            else if (category.equals("GLOBAL")) {

                long count = 0;
                long positive = 0;

                double sum = 0;
                double min = Double.MAX_VALUE;
                double max = Double.NEGATIVE_INFINITY;

                long minTime = Long.MAX_VALUE;
                long maxTime = Long.MIN_VALUE;

                for (Text value : values) {

                    String[] p = value.toString().split(",");

                    count += Long.parseLong(p[0]);
                    positive += Long.parseLong(p[1]);
                    sum += Double.parseDouble(p[2]);

                    min = Math.min(
                        min, Double.parseDouble(p[3])
                    );

                    max = Math.max(
                        max, Double.parseDouble(p[4])
                    );

                    minTime = Math.min(
                        minTime, Long.parseLong(p[5])
                    );

                    maxTime = Math.max(
                        maxTime, Long.parseLong(p[6])
                    );
                }

                context.write(
                    new Text("VALID_RECORDS"),
                    new Text(String.valueOf(count))
                );

                context.write(
                    new Text("POSITIVE_INTERACTIONS"),
                    new Text(String.valueOf(positive))
                );

                context.write(
                    new Text("POSITIVE_RATIO"),
                    new Text(String.valueOf(
                        (double) positive / count
                    ))
                );

                context.write(
                    new Text("AVERAGE_RATING"),
                    new Text(String.valueOf(sum / count))
                );

                context.write(
                    new Text("MIN_RATING"),
                    new Text(String.valueOf(min))
                );

                context.write(
                    new Text("MAX_RATING"),
                    new Text(String.valueOf(max))
                );

                context.write(
                    new Text("EARLIEST_TIMESTAMP"),
                    new Text(String.valueOf(minTime))
                );

                context.write(
                    new Text("LATEST_TIMESTAMP"),
                    new Text(String.valueOf(maxTime))
                );
            }
        }
    }

    // Driver
    public static void main(String[] args) throws Exception {

        if (args.length != 2) {

            System.err.println(
                "Usage: MovieLensProfiling <input> <output>"
            );

            System.exit(1);
        }

        Configuration conf = new Configuration();

        Job job = Job.getInstance(
            conf, "MovieLens Complete Profiling"
        );

        job.setJarByClass(MovieLensProfiling.class);

        job.setMapperClass(ProfileMapper.class);
        job.setCombinerClass(ProfileCombiner.class);
        job.setReducerClass(ProfileReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setNumReduceTasks(4);

        FileInputFormat.addInputPath(
            job, new Path(args[0])
        );

        FileOutputFormat.setOutputPath(
            job, new Path(args[1])
        );

        boolean success = job.waitForCompletion(true);

        System.out.println(
            "\n===== COMPLETE PROFILING COUNTERS ====="
        );

        for (ProfileCounters counter : ProfileCounters.values()) {

            System.out.println(
                counter.name() + "\t" +
                job.getCounters()
                   .findCounter(counter)
                   .getValue()
            );
        }

        System.exit(success ? 0 : 1);
    }
}
