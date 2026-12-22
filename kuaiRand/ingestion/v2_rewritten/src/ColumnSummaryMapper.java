import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/*
 * Job 1, stage 2 mapper: regroups the stage-1 counts by column.
 *
 *   input   one stage-1 line "column<TAB>value<TAB>count", e.g. "is_click<TAB>1<TAB>4437332"
 *   output  key = column ("is_click"), value = "value,count" ("1,4437332")
 *
 * The column name becomes the key, so the shuffle brings every (value, count) pair of one
 * column to the same reduce call, which can then compute that column's statistics.
 */
public class ColumnSummaryMapper extends Mapper<LongWritable, Text, Text, Text> {

  private final Text outKey = new Text();
  private final Text outValue = new Text();

  @Override
  public void map(LongWritable key, Text value, Context context)
      throws IOException, InterruptedException {
    String[] parts = value.toString().split("\t");
    if (parts.length != 3) {
      return; // not a stage-1 line
    }
    outKey.set(parts[0]);
    outValue.set(parts[1] + "," + parts[2]);
    context.write(outKey, outValue);
  }
}
