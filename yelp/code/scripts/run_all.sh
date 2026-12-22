#!/usr/bin/env bash
# Runs the whole Yelp pipeline in order on the NYU Dataproc cluster (about 1.5-2 hours):
#   build -> ingestion -> profiling -> cleaning -> profiling results -> Trino check -> experiment -> experiment results
# The download link must be set first (Yelp's direct link to Yelp-JSON.zip):
#   export YELP_URL='<link>' && bash scripts/run_all.sh
# Finished steps are skipped on a rerun, so the same command also resumes after an interruption.
set -e
cd "$(dirname "$0")/.."
bash scripts/00_build.sh             # compile the Java MapReduce jobs into yelp-mr.jar
bash scripts/01_ingest.sh            # download, stream the four JSON files into HDFS, verify record counts
bash scripts/02_profile_raw.sh       # jobs P1-P4: descriptive statistics of every file and column
bash scripts/03_clean.sh             # jobs C, C2, C3, C4: cleaned interactions, businesses, tips, check-ins
bash scripts/04_collect_results.sh   # profiling and cleaning results -> results/
bash scripts/trino_check.sh          # find Trino, Python and Hadoop Streaming; save the settings
bash scripts/05_recommend.sh         # experiment steps 3-6: MapReduce, Trino, Python MapReduce
bash scripts/06_collect_rec.sh       # experiment step 7 (Python): results/rec_yelp/*.csv
