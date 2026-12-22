#!/usr/bin/env bash
# Step 7 - Collect the small result files for the report into results/ (download that folder afterwards).
# Only aggregates, counters, and short redacted snippets are collected; the dataset itself stays in HDFS.
source "$(dirname "$0")/00_config.sh"
set -eu
need_jar

# Field profiles (a few dozen lines each)
hdfs dfs -cat "$OUT/p1_profile_raw/part-*"   | sort > "$RESULTS/p1_profile_raw.tsv"
hdfs dfs -cat "$OUT/p1_profile_clean/part-*" | sort > "$RESULTS/p1_profile_clean.tsv"

# Column statistics (job P4): one line per column
for f in review business business_clean tip checkin; do
  if hdfs dfs -test -e "$OUT/p4_columns_$f/_SUCCESS"; then
    hdfs dfs -cat "$OUT/p4_columns_$f/part-*" | sort -t$'\t' -k2,2 > "$RESULTS/p4_columns_$f.tsv"
  fi
done
for f in tip_clean checkin_clean; do                       # first lines of the cleaned tips and check-ins
  if hdfs dfs -test -e "$OUT/$f/_SUCCESS"; then
    { hdfs dfs -cat "$OUT/$f/part-*" 2>/dev/null | head -5 || true; } > "$RESULTS/snippet_$f.tsv"
  fi
done

# Join results: per-state totals, and the first orphan businesses (if any)
hdfs dfs -cat "$OUT/p3_join/part-*" | grep '^S' > "$RESULTS/p3_states.tsv" || true
hdfs dfs -cat "$OUT/p3_join/part-*" 2>/dev/null | grep '^O' | head -50 > "$RESULTS/p3_orphans_sample.tsv" || true

# Examples of duplicates / repeat pairs (IDs only)
hdfs dfs -cat "$OUT/p2_entities_raw/part-*" 2>/dev/null | grep -e '^E' -e '^P' -e '^R' | head -50 > "$RESULTS/p2_duplicates_sample.tsv" || true

# Counters from every job log -> job \t counter \t value   (our counters are in the group "yelp")
: > "$RESULTS/counters.tsv"
for log in "$LOGS"/*.log; do
  job=$(basename "$log" .log)
  awk -v job="$job" '/^[[:space:]]+yelp[[:space:]]*$/ {grab=1; next}
                     grab && /=/ {gsub(/^[[:space:]]+/, ""); split($0, kv, "="); print job "\t" kv[1] "\t" kv[2]; next}
                     grab {grab=0}' "$log" >> "$RESULTS/counters.tsv"
done

# Snippets for the report: review text is replaced by its length (Yelp's terms forbid displaying review text)
# ("|| true": hdfs dfs -cat reports an error once head has its lines; that must not end the script)
{ hdfs dfs -cat "$RAW_REVIEW"   2>/dev/null | head -5 || true; } | java -cp "$JAR" yelp.RedactSnippet > "$RESULTS/snippet_review_raw.jsonl"
{ hdfs dfs -cat "$RAW_BUSINESS" 2>/dev/null | head -3 || true; } | java -cp "$JAR" yelp.RedactSnippet > "$RESULTS/snippet_business_raw.jsonl"
for f in tip checkin; do                                    # raw tips (text removed) and check-ins (times shortened)
  var="RAW_$(echo "$f" | tr a-z A-Z)"
  if hdfs dfs -test -e "${!var}"; then
    { hdfs dfs -cat "${!var}" 2>/dev/null | head -3 || true; } | java -cp "$JAR" yelp.RedactSnippet > "$RESULTS/snippet_${f}_raw.jsonl"
  fi
done
{ hdfs dfs -cat "$OUT/clean/part-r-00000" 2>/dev/null | head -10 || true; } > "$RESULTS/snippet_clean.tsv"
{ hdfs dfs -cat "$OUT/business_clean/part-*" 2>/dev/null | head -5 || true; } > "$RESULTS/snippet_business_clean.tsv"

# HDFS sizes of inputs and outputs
hdfs dfs -du -s -h "$RAW_REVIEW" "$RAW_BUSINESS" "$OUT/clean" "$OUT/business_clean" > "$RESULTS/hdfs_sizes.txt"
hdfs dfs -cat "$OUT/clean/part-*" | wc -l > "$RESULTS/clean_line_count.txt"
hdfs dfs -cat "$OUT/business_clean/part-*" | wc -l > "$RESULTS/business_clean_line_count.txt"

ls -la "$RESULTS"
echo "Next: tar -czf ~/yelp_results.tar.gz -C $PROJECT results logs   and download it."
