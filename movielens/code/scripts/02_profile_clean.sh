#!/usr/bin/env bash
# Step 2 - Profiling and cleaning (MovieLens 32M), three Java MapReduce jobs from rec-mr.jar:
#   P1 MovieLensProfiling  $RAW_RATINGS -> $PROFILE   validity checks, rating and yearly distributions, user and movie
#                          activity, duplicate events, global statistics (counters in logs/movielens_p1_profile.log)
#   C1 MovieLensCleaning   $RAW_RATINGS -> $CLEANED   valid records with rating >= 4.0, one per (user, movie, time),
#                          written as user \t movie \t UTC date
#   C2 ToEpoch             $CLEANED     -> $EPOCH     the date as Unix seconds: user \t movie \t epoch, the input format
#                          of the experiment (scripts/05_recommend.sh)
#   bash scripts/00_build.sh          (once)
#   bash scripts/02_profile_clean.sh
# A job whose output already finished (_SUCCESS) is skipped; REPLACE=1 runs all three again.
source "$(dirname "$0")/00_config.sh"
set -eu
need_jar
hdfs dfs -test -e "$RAW_RATINGS" || { echo "ERROR: no ratings in $RAW_RATINGS: run scripts/01_ingest.sh first"; exit 1; }

job movielens_p1_profile "$PROFILE" MovieLensProfiling "$RAW_RATINGS"
job movielens_c1_clean   "$CLEANED" MovieLensCleaning  "$RAW_RATINGS"
job movielens_c2_to_epoch "$EPOCH" ToEpoch \
  -D mapreduce.job.name="movielens-to-epoch" -D user.col=0 -D item.col=1 -D time.col=2 \
  "$CLEANED"

counters() { [ -f "$LOGS/$1.log" ] && grep -E "$2" "$LOGS/$1.log" | sed 's/^[[:space:]]*/   /' || true; }
echo "== profiling counters:";  counters movielens_p1_profile "TOTAL_RECORDS|INVALID|DISTINCT"
echo "== cleaning counters:";   counters movielens_c1_clean "TOTAL_RECORDS|INVALID_RECORDS|NON_POSITIVE|UNIQUE_POSITIVE|DUPLICATE"
echo "== conversion counters:"; counters movielens_c2_to_epoch "lines_(converted|skipped)"
echo "== first lines of $EPOCH:"
hdfs dfs -cat "$EPOCH/part-*" | head -n 3 || true
echo "Next: bash scripts/trino_check.sh (once), then bash scripts/05_recommend.sh"
