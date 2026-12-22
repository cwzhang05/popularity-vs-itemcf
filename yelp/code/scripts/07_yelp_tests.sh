#!/usr/bin/env bash
# Yelp robustness tests (extra analysis of the final report): the whole experiment (scripts/05_recommend.sh, then
# scripts/06_collect_rec.sh) again with ONE setting changed at a time. Every test has its own HDFS folder
# ($BASE/rec_<test>), its own logs (logs/yelp_<test>_*.log) and its own results (results/rec_yelp_<test>/), so the
# main results in $BASE/rec and results/rec_yelp are not touched. Each test takes about 10 minutes.
#   bash scripts/07_yelp_tests.sh                     # every test below, one after another
#   bash scripts/07_yelp_tests.sh base minlikes5      # only these tests
# A finished test is skipped when the script is run again, so the same command also resumes after an interruption.
#
#   test       changed setting                       question
#   base       none (90/10 split, 30-day window,     main settings again, now with the blended lists
#              users with 10+ likes, h = 1,3,5,10)   (blend_recent, blend_group)
#   window7    recent popularity over 7 days         does the length of the recent window matter?
#   window90   recent popularity over 90 days
#   minlikes5  users with 5+ likes, h = 1,3,5        do users with 5-9 likes give the same answer?
#   split80    cutoff at 80% of the interactions     does the answer depend on where we split time?
#   split95    cutoff at 95% of the interactions
source "$(dirname "$0")/00_config.sh"
set -eu

TESTS=${*:-base window7 window90 minlikes5 split80 split95}
for t in $TESTS; do
  case $t in
    base)      VARS=() ;;
    window7)   VARS=(RECENT_DAYS=7) ;;
    window90)  VARS=(RECENT_DAYS=90) ;;
    minlikes5) VARS=(MIN_TRAIN=5 HS=1,3,5) ;;
    split80)   VARS=(SPLIT=0.8) ;;
    split95)   VARS=(SPLIT=0.95) ;;
    *) echo "ERROR: unknown test '$t' (tests: base window7 window90 minlikes5 split80 split95)"; exit 1 ;;
  esac
  echo
  echo "======== test $t ($(date '+%H:%M')): ${VARS[*]+${VARS[*]}}"
  env ${VARS[@]+"${VARS[@]}"} DATASET=yelp RUN="yelp_$t" REC="$BASE/rec_$t" bash "$PROJECT/scripts/05_recommend.sh"
  env DATASET=yelp RUN="yelp_$t" REC="$BASE/rec_$t" bash "$PROJECT/scripts/06_collect_rec.sh"
done

echo
echo "======== done ($(date '+%H:%M')). Recall@20 by test (main methods):"
for t in $TESTS; do
  f="$RESULTS/rec_yelp_$t/metrics.csv"
  [ -f "$f" ] || continue
  awk -F, -v t="$t" 'NR > 1 && $3 ~ /^(itemcf|pop_recent|pop_group|blend_recent|blend_group)$/ {
    printf "%-10s h=%-3s %-13s users=%-7s recall=%s\n", t, $2, $3, $4, $5}' "$f"
done
echo
echo "Download all test results:"
echo "  cd $PROJECT && tar -czf ~/yelp_tests.tar.gz results/rec_yelp_*   (then Download File)"
