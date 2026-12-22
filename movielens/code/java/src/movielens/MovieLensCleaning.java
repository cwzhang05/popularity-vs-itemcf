
import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;


public class MovieLensCleaning {

    // Counters
    public enum CleaningCounters {
        TOTAL_RECORDS,
        INVALID_RECORDS,
        MISSING_FIELDS,
        INVALID_FIELD_COUNT,
        INVALID_USER_ID,
        INVALID_MOVIE_ID,
        INVALID_RATING,
        INVALID_TIMESTAMP,
        NON_POSITIVE_RECORDS,
        POSITIVE_CANDIDATES,
        UNIQUE_POSITIVE_EVENTS,
        DUPLICATE_RECORDS_REMOVED
    }

    // Mapper
    public static class CleaningMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        private final Text outKey = new Text();
        private final Text outValue = new Text();

        @Override
        protected void map(
                LongWritable key,
                Text value,
                Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            // Skip CSV header
            if (line.startsWith("userId,")) {
                return;
            }

            context.getCounter(
                CleaningCounters.TOTAL_RECORDS
            ).increment(1);

            String[] fields = line.split(",", -1);

            // Check number of fields
            if (fields.length != 4) {

                context.getCounter(
                    CleaningCounters.INVALID_FIELD_COUNT
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Check missing fields
            for (String field : fields) {

                if (field.trim().isEmpty()) {

                    context.getCounter(
                        CleaningCounters.MISSING_FIELDS
                    ).increment(1);

                    context.getCounter(
                        CleaningCounters.INVALID_RECORDS
                    ).increment(1);

                    return;
                }
            }

            int userId;
            int movieId;
            double rating;
            long timestamp;

            // Parse user ID
            try {
                userId = Integer.parseInt(fields[0].trim());
            } catch (NumberFormatException e) {

                context.getCounter(
                    CleaningCounters.INVALID_USER_ID
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Parse movie ID
            try {
                movieId = Integer.parseInt(fields[1].trim());
            } catch (NumberFormatException e) {

                context.getCounter(
                    CleaningCounters.INVALID_MOVIE_ID
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Parse rating
            try {
                rating = Double.parseDouble(fields[2].trim());
            } catch (NumberFormatException e) {

                context.getCounter(
                    CleaningCounters.INVALID_RATING
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Parse timestamp
            try {
                timestamp = Long.parseLong(fields[3].trim());
            } catch (NumberFormatException e) {

                context.getCounter(
                    CleaningCounters.INVALID_TIMESTAMP
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Validate user ID
            if (userId <= 0) {

                context.getCounter(
                    CleaningCounters.INVALID_USER_ID
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Validate movie ID
            if (movieId <= 0) {

                context.getCounter(
                    CleaningCounters.INVALID_MOVIE_ID
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Validate rating
            if (!Double.isFinite(rating)
                    || rating < 0.5
                    || rating > 5.0
                    || Math.abs(
                        rating * 2 - Math.round(rating * 2)
                    ) > 0.000001) {

                context.getCounter(
                    CleaningCounters.INVALID_RATING
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Validate timestamp
            if (timestamp < 0) {

                context.getCounter(
                    CleaningCounters.INVALID_TIMESTAMP
                ).increment(1);

                context.getCounter(
                    CleaningCounters.INVALID_RECORDS
                ).increment(1);

                return;
            }

            // Keep only positive interactions
            if (rating < 4.0) {

                context.getCounter(
                    CleaningCounters.NON_POSITIVE_RECORDS
                ).increment(1);

                return;
            }

            context.getCounter(
                CleaningCounters.POSITIVE_CANDIDATES
            ).increment(1);

            // Construct event key
            String eventKey =
                userId + "|" + movieId + "|" + timestamp;

            outKey.set(eventKey);

            // Store original fields
            outValue.set(
                userId + "," + movieId + "," + timestamp
            );

            context.write(outKey, outValue);
        }
    }

    // Reducer
    public static class CleaningReducer
            extends Reducer<Text, Text, Text, Text> {

        private final Text outKey = new Text();
        private final Text outValue = new Text();
        private static final DateTimeFormatter DATE_FORMATTER =
   	    DateTimeFormatter.ofPattern("yyyy-MM-dd")
        	.withZone(ZoneOffset.UTC);

        @Override
        protected void reduce(
                Text key,
                Iterable<Text> values,
                Context context)
                throws IOException, InterruptedException {

            long count = 0;

            String selectedRecord = null;

            // Count occurrences of this event
            for (Text value : values) {

                count++;

                if (selectedRecord == null) {
                    selectedRecord = value.toString();
                }
            }

            // Remove duplicate occurrences
            if (count > 1) {

                context.getCounter(
                    CleaningCounters.DUPLICATE_RECORDS_REMOVED
                ).increment(count - 1);
            }

            // One unique positive event remains
            context.getCounter(
                CleaningCounters.UNIQUE_POSITIVE_EVENTS
            ).increment(1);

            // Output: userId<TAB>movieId,timestamp
            String[] fields = selectedRecord.split(",");

	    String userId = fields[0];
	    String movieId = fields[1];
	    String timestamp = fields[2];

	    // Convert Unix timestamp to readable UTC date
	    long epochSeconds = Long.parseLong(timestamp);

	    String date = DATE_FORMATTER.format(
   	 	Instant.ofEpochSecond(epochSeconds)
	    );

	    outKey.set(userId);
	    outValue.set(
	        movieId + "\t" + date
	    );

	    context.write(outKey, outValue);

        }
    }

    // Driver
    public static void main(String[] args) throws Exception {

        if (args.length != 2) {

            System.err.println(
                "Usage: MovieLensCleaning <input> <output>"
            );

            System.exit(1);
        }

        Configuration conf = new Configuration();

        Job job = Job.getInstance(
            conf, "MovieLens Data Cleaning"
        );

        job.setJarByClass(MovieLensCleaning.class);

        job.setMapperClass(CleaningMapper.class);
        job.setReducerClass(CleaningReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Multiple reducers distribute event keys
        job.setNumReduceTasks(4);

        FileInputFormat.addInputPath(
            job, new Path(args[0])
        );

        FileOutputFormat.setOutputPath(
            job, new Path(args[1])
        );

        boolean success = job.waitForCompletion(true);

        System.out.println(
            "\n CLEANING COUNTERS"
        );

        for (CleaningCounters counter :
                CleaningCounters.values()) {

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
