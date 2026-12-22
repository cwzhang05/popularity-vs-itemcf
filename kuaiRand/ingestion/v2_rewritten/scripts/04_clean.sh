#!/usr/bin/env bash
# Step 4: clean the raw logs with Job 2, then profile the cleaned data with Job 3.

# Load the shared settings (00_config.sh).
source "$(dirname "$0")/00_config.sh"

# Delete the outputs of an earlier run (Hadoop does not overwrite an output folder).
hdfs dfs -rm -r -f $CLEAN $TMP/entity_clean $PROFILE/entity_clean

# Job 2: keep valid likes, remove duplicate events, and write user_id,item_id,timestamp.
# The counter table (how many rows each rule removed) is saved for the report.
hadoop jar "$JAR" CleanDriver $RAW_LOGS $CLEAN \
  | tee "$RESULTS/job2_counters.txt"

# Job 3 again, now on the cleaned data. It is the same program as in step 3; it recognises
# the 3-field cleaned format by itself, so the before and after numbers are computed in
# exactly the same way and can be compared directly.
hadoop jar "$JAR" EntityProfileDriver $CLEAN $TMP/entity_clean $PROFILE/entity_clean \
  | tee "$RESULTS/job3_clean_counters.txt"
