#!/usr/bin/env bash
# Runs the whole pipeline, steps 1 to 5, in order. Each step is also a script of its own
# and can be rerun alone, e.g. after changing a cleaning rule only 02, 04 and 05 are needed.
#
# Run on the NYU Dataproc master node, from the submission folder:
#   bash scripts/run_all.sh 2>&1 | tee run.log
# (2>&1 | tee run.log keeps a copy of everything printed, Hadoop's messages included.)

# Stop at the first error, as in 00_config.sh.
set -euo pipefail

# The folder that holds this script, so the steps are found from any working directory.
HERE="$(dirname "$0")"

# The five steps in order. Because of set -e, a failing step stops the pipeline, so a
# later step never runs on missing or half-finished input.
echo "######## 1/5 ingestion";          bash "$HERE/01_ingest.sh"
echo "######## 2/5 build the jar";      bash "$HERE/02_build.sh"
echo "######## 3/5 profile raw logs";   bash "$HERE/03_profile_raw.sh"
echo "######## 4/5 clean + profile";    bash "$HERE/04_clean.sh"
echo "######## 5/5 collect results";    bash "$HERE/05_collect_results.sh"
echo "Done. Result files are in results/."
