#!/usr/bin/env bash
# Step 5: copy the results and data snippets out of HDFS into results/ for the report.

# Load the shared settings (00_config.sh).
source "$(dirname "$0")/00_config.sh"

# The result files of the three jobs. Each job folder holds part-r-00000 (one reducer)
# and an empty _SUCCESS marker; part-r-* matches the result file(s) only.
hdfs dfs -cat $PROFILE/columns_raw/part-r-*  > "$RESULTS/job1_columns_raw.txt"
hdfs dfs -cat $PROFILE/entity_raw/part-r-*   > "$RESULTS/job3_entity_raw.txt"
hdfs dfs -cat $PROFILE/entity_clean/part-r-* > "$RESULTS/job3_entity_clean.txt"

# Data snippets: the header and the first 20 rows of a raw log, and the first 20 cleaned
# records. head stops reading early, which makes hdfs dfs -cat end with a "broken pipe"
# error; "|| true" tells the script that this is expected and not a failure.
hdfs dfs -cat $RAW_LOGS/log_standard_4_22_to_5_08_1k.csv | head -n 21 > "$RESULTS/snippet_raw.csv" || true
hdfs dfs -cat $CLEAN/part-r-00000 | head -n 20 > "$RESULTS/snippet_clean.csv" || true

# The sizes of the HDFS zones, for the report.
hdfs dfs -du -s -h $H/raw $H/clean $H/profile | tee "$RESULTS/hdfs_sizes.txt"

# The stage-1 folders of Jobs 1 and 3 were only needed as input of stage 2.
# -skipTrash deletes them at once instead of moving them to the HDFS trash.
hdfs dfs -rm -r -f -skipTrash $TMP

# List the collected files as a final check.
ls -l "$RESULTS"
