import java.util.Map;
import java.util.TreeMap;

/*
 * CountTableStats: statistics computed from a "count table".
 *
 * A count table is a TreeMap that stores each distinct value once, together with how many
 * times it occurs. The list [1, 1, 1, 1, 2, 2, 3, 4, 5, 5, 5] becomes the table
 * {1=4, 2=2, 3=1, 4=1, 5=3}.
 *
 * This is Method 2 of the "median and standard deviation" example in Lecture 5
 * (MapReduce design patterns I). The reducer cannot keep 11.8 million watch times in a
 * list, but the column play_time_ms has only about 248,000 different values, so its count
 * table fits easily in memory. A TreeMap keeps its keys in ascending order, so walking it
 * from the first entry to the last visits the values in sorted order, exactly as if the
 * whole list had been sorted. That is what a median or a quartile needs.
 *
 * Both Job 1 (column values) and Job 3 (history lengths) use these methods, so the
 * statistics are computed the same way everywhere.
 */
public class CountTableStats {

  // n: the number of values in the original list = the sum of all counts.
  public static long total(TreeMap<Long, Long> table) {
    long n = 0;
    for (Map.Entry<Long, Long> entry : table.entrySet()) {
      n += entry.getValue();
    }
    return n;
  }

  // The sum of the original list = sum of value * count.
  public static long sum(TreeMap<Long, Long> table) {
    long sum = 0;
    for (Map.Entry<Long, Long> entry : table.entrySet()) {
      sum += entry.getKey() * entry.getValue();
    }
    return sum;
  }

  // Mean = (sum of value * count) / n. Computed in double, because the sum of a column
  // such as play_time_ms over 11.8 million rows is very large.
  public static double mean(TreeMap<Long, Long> table) {
    double sum = 0;
    for (Map.Entry<Long, Long> entry : table.entrySet()) {
      sum += (double) entry.getKey() * entry.getValue();
    }
    return sum / total(table);
  }

  /*
   * Sample standard deviation, computed as in the lecture: first the mean, then a second
   * pass that adds (value - mean)^2 once for every occurrence of the value, divided by
   * n - 1. A count of c means the value occurs c times, so its squared distance is
   * multiplied by c instead of being added c times.
   */
  public static double stdDev(TreeMap<Long, Long> table) {
    long n = total(table);
    if (n < 2) {
      return 0.0;
    }
    double mean = mean(table);
    double sumOfSquares = 0;
    for (Map.Entry<Long, Long> entry : table.entrySet()) {
      double distance = entry.getKey() - mean;
      sumOfSquares += distance * distance * entry.getValue();
    }
    return Math.sqrt(sumOfSquares / (n - 1));
  }

  /*
   * Percentile by the nearest-rank rule: the q-th percentile is the value at position
   * ceil(q * n) of the sorted list (positions start at 1).
   *
   * Example with the table above (n = 11): the median (q = 0.5) is at position
   * ceil(5.5) = 6. Walking the table, the running count is 4 after value 1 and 6 after
   * value 2, so position 6 holds the value 2. In the sorted list
   * [1, 1, 1, 1, 2, 2, ...] the 6th element is indeed 2.
   *
   * Unlike the lecture example, the median of an even-sized list is not the average of
   * the two middle values. The nearest-rank rule always returns a value that really occurs
   * (a whole number of milliseconds or likes), and the same rule works for every
   * percentile (25%, 50%, 75%, 90%, 99%).
   */
  public static long percentile(TreeMap<Long, Long> table, double q) {
    long n = total(table);
    long position = (long) Math.ceil(q * n);
    if (position < 1) {
      position = 1;
    }
    long seen = 0;
    for (Map.Entry<Long, Long> entry : table.entrySet()) {
      seen += entry.getValue();
      if (seen >= position) {
        return entry.getKey();
      }
    }
    return table.lastKey();
  }

  // The most frequent value (the mode). On a tie, the smaller value wins, because the
  // table is visited in ascending order and only a strictly larger count replaces it.
  public static long mode(TreeMap<Long, Long> table) {
    long bestValue = table.firstKey();
    long bestCount = -1;
    for (Map.Entry<Long, Long> entry : table.entrySet()) {
      if (entry.getValue() > bestCount) {
        bestCount = entry.getValue();
        bestValue = entry.getKey();
      }
    }
    return bestValue;
  }

  // How many values are at least the given threshold, e.g. users with >= 10 likes.
  public static long countAtLeast(TreeMap<Long, Long> table, long threshold) {
    long count = 0;
    for (Map.Entry<Long, Long> entry : table.entrySet()) {
      if (entry.getKey() >= threshold) {
        count += entry.getValue();
      }
    }
    return count;
  }

  /*
   * Gini coefficient: how unequally the total is shared. 0 means every user (or video)
   * has the same number of interactions; a value close to 1 means a few have almost all.
   *
   * With the values sorted ascending as x_1 <= x_2 <= ... <= x_n, the formula is
   *     G = 2 * (1*x_1 + 2*x_2 + ... + n*x_n) / (n * (x_1 + ... + x_n))  -  (n + 1) / n
   * The rank i weights each value: if the large values sit at high ranks and the rest are
   * small, the weighted sum is large and G approaches 1.
   *
   * The count table is already sorted, so the loop below just hands out the ranks 1, 2,
   * 3, ... in order, once for every occurrence of every value.
   */
  public static double gini(TreeMap<Long, Long> table) {
    long n = total(table);
    long rank = 0;
    double weightedSum = 0;
    double sum = 0;
    for (Map.Entry<Long, Long> entry : table.entrySet()) {
      long value = entry.getKey();
      for (long k = 0; k < entry.getValue(); k++) {
        rank++;
        weightedSum += (double) rank * value;
        sum += value;
      }
    }
    return 2.0 * weightedSum / (n * sum) - (n + 1.0) / n;
  }
}
