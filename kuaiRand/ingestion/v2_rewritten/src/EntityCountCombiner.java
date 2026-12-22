import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/*
 * Job 3, stage 1 combiner: shrinks each map task's output before the shuffle.
 *
 *   TIME_MIN -> the smallest of the values
 *   TIME_MAX -> the largest of the values
 *   any other key (U|, I|, P|, E|) -> the sum of the values
 *
 * All three operations are associative and commutative (as in the MinMaxCount example of
 * Lecture 5), so combining partial results first does not change the final answer:
 * min(min(a, b), min(c)) = min(a, b, c), and the same holds for max and sum.
 * The input and output types are the same (Text, LongWritable), which a combiner requires.
 *
 * The reducer uses the same rule through the static method combine().
 */
public class EntityCountCombiner extends Reducer<Text, LongWritable, Text, LongWritable> {

  private final LongWritable result = new LongWritable();

  @Override
  public void reduce(Text key, Iterable<LongWritable> values, Context context)
      throws IOException, InterruptedException {
    result.set(combine(key.toString(), values));
    context.write(key, result);
  }

  // Min for TIME_MIN, max for TIME_MAX, sum for every counting key.
  public static long combine(String key, Iterable<LongWritable> values) {
    if (key.equals("TIME_MIN")) {
      long min = Long.MAX_VALUE;
      for (LongWritable v : values) {
        min = Math.min(min, v.get());
      }
      return min;
    }
    if (key.equals("TIME_MAX")) {
      long max = Long.MIN_VALUE;
      for (LongWritable v : values) {
        max = Math.max(max, v.get());
      }
      return max;
    }
    long sum = 0;
    for (LongWritable v : values) {
      sum += v.get();
    }
    return sum;
  }
}
