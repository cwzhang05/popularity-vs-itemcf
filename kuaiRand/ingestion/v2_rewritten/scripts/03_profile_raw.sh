#!/usr/bin/env bash
# Step 3: profile the raw logs (before cleaning) with Job 1 and Job 3.

# Load the shared settings (00_config.sh).
source "$(dirname "$0")/00_config.sh"

# Hadoop refuses to write into an output folder that already exists (so that a finished
# result is never overwritten by mistake). Delete the outputs of an earlier run first;
# -f makes this a no-op when the folders do not exist yet.
hdfs dfs -rm -r -f $TMP/columns $PROFILE/columns_raw $TMP/entity_raw $PROFILE/entity_raw

# Job 1: statistics of every column of the raw logs. Arguments: input folder, folder for
# the stage-1 counts, output folder. Hadoop's progress messages go to the screen (standard
# error); the counter table that the driver prints (standard output) is also saved by tee.
hadoop jar "$JAR" ColumnProfileDriver $RAW_LOGS $TMP/columns $PROFILE/columns_raw \
  | tee "$RESULTS/job1_counters.txt"

# Job 3 on the raw logs: users, videos, history lengths, duplicates and time range
# before cleaning. Same argument order as Job 1.
hadoop jar "$JAR" EntityProfileDriver $RAW_LOGS $TMP/entity_raw $PROFILE/entity_raw \
  | tee "$RESULTS/job3_raw_counters.txt"
