#!/usr/bin/env bash
# Step 6 - Clean the data, then profile the result (before/after comparison).
# Rerunning this step skips the jobs that already finished (REPLACE=1 reruns all of them).
source "$(dirname "$0")/00_config.sh"
set -eu
need_jar

# C: reviews -> positive interactions. Drops invalid records (malformed JSON, missing IDs, stars outside 1-5,
#    bad or out-of-range dates) and 1-3 star reviews, removes duplicate events (same user, business, second),
#    writes user_id \t business_id \t timestamp.
job c_clean "$OUT/clean" yelp.CleanJob -D mapreduce.job.reduces=8 "$RAW_REVIEW"

# P1 and P2 again, on the cleaned interactions
job p1_profile_clean  "$OUT/p1_profile_clean"  yelp.ProfileJob -D yelp.format=clean "$OUT/clean"
job p2_entities_clean "$OUT/p2_entities_clean" yelp.EntityJob  -D yelp.format=clean -D mapreduce.job.reduces=8 "$OUT/clean"

# C2: businesses -> one clean row per business, missing and malformed values handled field by field ("\N" = missing)
job c2_clean_business "$OUT/business_clean" yelp.BusinessCleanJob "$RAW_BUSINESS"

# P4 again, on the cleaned business table
job p4_columns_business_clean "$OUT/p4_columns_business_clean" yelp.ColumnStatsJob -D yelp.file=business_clean \
  "$OUT/business_clean"

# C3, C4: tips -> user 	 business 	 time;  check-ins -> business 	 time  (if ingested)
if hdfs dfs -test -e "$RAW_TIP"; then
  job c3_clean_tip "$OUT/tip_clean" yelp.TipCleanJob -D mapreduce.job.reduces=4 "$RAW_TIP"
fi
if hdfs dfs -test -e "$RAW_CHECKIN"; then
  job c4_clean_checkin "$OUT/checkin_clean" yelp.CheckinCleanJob -D mapreduce.job.reduces=4 "$RAW_CHECKIN"
fi

echo; echo "Cleaning done. First lines of the cleaned interactions:"
{ hdfs dfs -cat "$OUT/clean/part-*" 2>/dev/null | head -5 || true; }
echo; echo "First lines of the cleaned business table:"
{ hdfs dfs -cat "$OUT/business_clean/part-*" 2>/dev/null | head -3 || true; }
echo; echo "Cleaned business columns (P4):"
show_columns "$OUT/p4_columns_business_clean"
