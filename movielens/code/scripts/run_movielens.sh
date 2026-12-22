#!/usr/bin/env bash
# The whole MovieLens pipeline in one command. Every step skips work that already finished.
#   nohup bash scripts/run_movielens.sh > run_movielens.log 2>&1 &     then: tail -f run_movielens.log
set -eu
cd "$(dirname "$0")/.."
[ -f rec-mr.jar ] || bash scripts/00_build.sh
bash scripts/01_ingest.sh          # step 1: download, upload ratings.csv
bash scripts/02_profile_clean.sh   # step 2: profiling, cleaning, timestamps to epoch seconds
bash scripts/05_recommend.sh       # steps 3-6: split, popularity and ItemCF (MapReduce), users (Trino), lists (Python)
bash scripts/06_collect_rec.sh     # step 7: metrics, bootstrap intervals, the six CSV files
