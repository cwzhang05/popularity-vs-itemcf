#!/usr/bin/env bash
# Step 5 - Profile the raw data with Java MapReduce jobs. Job logs (with counters) are saved in logs/.
# Rerunning this step skips the jobs that already finished (REPLACE=1 reruns all of them).
source "$(dirname "$0")/00_config.sh"
set -eu
need_jar

# P1: record-level profile of the reviews (validity, star and year distributions, text length, time range).
job p1_profile_raw "$OUT/p1_profile_raw" yelp.ProfileJob -D yelp.format=raw "$RAW_REVIEW"

# P2: users, businesses, history lengths, duplicate events, repeat user-business pairs, duplicate review IDs.
job p2_entities_raw "$OUT/p2_entities_raw" yelp.EntityJob -D yelp.format=raw -D mapreduce.job.reduces=8 "$RAW_REVIEW"

# P3: reduce-side join of reviews with businesses (MultipleInputs; no combiner; one reducer for exact state totals).
job p3_join "$OUT/p3_join" yelp.JoinJob "$RAW_REVIEW" "$RAW_BUSINESS"

# P4: descriptive statistics of every column (count, missing, distinct, min, quartiles, median, max, mean, std dev),
#     for the review file and the business file. Two MapReduce stages each: histograms, then the summary.
job p4_columns_review   "$OUT/p4_columns_review"   yelp.ColumnStatsJob -D yelp.file=review   "$RAW_REVIEW"
job p4_columns_business "$OUT/p4_columns_business" yelp.ColumnStatsJob -D yelp.file=business "$RAW_BUSINESS"

# P4 for the two extra files used by the experiment (if ingested): tips and check-ins
if hdfs dfs -test -e "$RAW_TIP"; then
  job p4_columns_tip "$OUT/p4_columns_tip" yelp.ColumnStatsJob -D yelp.file=tip "$RAW_TIP"
fi
if hdfs dfs -test -e "$RAW_CHECKIN"; then
  job p4_columns_checkin "$OUT/p4_columns_checkin" yelp.ColumnStatsJob -D yelp.file=checkin "$RAW_CHECKIN"
fi

echo; echo "Raw profiling done. Review profile (P1):"
hdfs dfs -cat "$OUT/p1_profile_raw/part-*" | sort
echo; echo "Review columns (P4; text columns show the length in characters, date the day):"
show_columns "$OUT/p4_columns_review"
echo; echo "Business columns (P4):"
show_columns "$OUT/p4_columns_business"
for f in tip checkin; do
  if hdfs dfs -test -e "$OUT/p4_columns_$f/_SUCCESS"; then echo; echo "${f^} columns (P4):"; show_columns "$OUT/p4_columns_$f"; fi
done
