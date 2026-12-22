#!/usr/bin/env bash
# Step 4 - Quick test before the full run: every job runs on the cluster (YARN), exactly like the real run,
# but on small sample files, so mistakes show up in a few minutes instead of an hour.
#   bash scripts/local_test.sh <review sample> <business sample>
# Make the samples with, for example:
#   hdfs dfs -cat $RAW_REVIEW 2>/dev/null | head -20000 > ~/rbda_project/review_sample.json
#   hdfs dfs -cat $RAW_BUSINESS 2>/dev/null | head -2000 > ~/rbda_project/business_sample.json
source "$(dirname "$0")/00_config.sh"
set -eu
need_jar

TEST=$BASE/test                                           # HDFS folder for the test; replaced on every run
hdfs dfs -rm -r -f -skipTrash "$TEST" > /dev/null 2>&1 || true
hdfs dfs -mkdir -p "$TEST"
hdfs dfs -put -f "$1" "$TEST/review_sample.json"
hdfs dfs -put -f "$2" "$TEST/business_sample.json"
REV=$TEST/review_sample.json
BIZ=$TEST/business_sample.json
T=$(mktemp -d)                                            # job logs

run() {   # name, then the job arguments (the output folder is $TEST/<name>)
  local name=$1; shift
  if hadoop jar "$JAR" "$@" > "$T/$name.log" 2>&1; then
    echo "== $name: OK, $(hdfs dfs -cat "$TEST/$name/part-*" | wc -l) output lines"
    awk '/^[[:space:]]+yelp[[:space:]]*$/ {g=1; next} g && /=/ {gsub(/^[[:space:]]+/, "     "); print; next} g {g=0}' "$T/$name.log"
  else
    echo "== $name: FAILED. First error lines, then the end of the log ($T/$name.log):"
    grep -m 5 -i -E "exception|error" "$T/$name.log" || true
    tail -20 "$T/$name.log"
    exit 1
  fi
}

run p1_profile_raw    yelp.ProfileJob -D yelp.format=raw   "$REV" "$TEST/p1_profile_raw"
run p2_entities_raw   yelp.EntityJob  -D yelp.format=raw   "$REV" "$TEST/p2_entities_raw"
run p3_join           yelp.JoinJob                         "$REV" "$BIZ" "$TEST/p3_join"
run c_clean           yelp.CleanJob                        "$REV" "$TEST/c_clean"
run p1_profile_clean  yelp.ProfileJob -D yelp.format=clean "$TEST/c_clean" "$TEST/p1_profile_clean"
run p2_entities_clean yelp.EntityJob  -D yelp.format=clean "$TEST/c_clean" "$TEST/p2_entities_clean"
run p4_columns_review   yelp.ColumnStatsJob -D yelp.file=review   "$REV" "$TEST/p4_columns_review"
run p4_columns_business yelp.ColumnStatsJob -D yelp.file=business "$BIZ" "$TEST/p4_columns_business"
run c2_clean_business   yelp.BusinessCleanJob                     "$BIZ" "$TEST/c2_clean_business"
run p4_columns_business_clean yelp.ColumnStatsJob -D yelp.file=business_clean "$TEST/c2_clean_business" "$TEST/p4_columns_business_clean"

echo; echo "== p1_profile_raw output"; hdfs dfs -cat "$TEST/p1_profile_raw/part-*" | sort
echo; echo "== first lines of the cleaned table"; { hdfs dfs -cat "$TEST/c_clean/part-*" 2>/dev/null | head -5 || true; }
echo; echo "== review columns (P4)"; show_columns "$TEST/p4_columns_review"
echo; echo "== business columns (P4)"; show_columns "$TEST/p4_columns_business"
echo; echo "All ten jobs passed. Test outputs are in HDFS at $TEST (they are replaced on the next test run)."
