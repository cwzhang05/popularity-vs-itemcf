#!/usr/bin/env bash
# Shared settings. Every other script reads this file with "source", so each path and
# name is written only once.

# Stop at the first command that fails (-e), at the use of an undefined variable (-u), and
# when any command inside a pipeline fails (pipefail). Without pipefail, a failed
# "hadoop jar ... | tee file" would look successful, because tee itself succeeds.
set -euo pipefail

# The submission folder (the parent of scripts/), found from this file's own location.
# This lets the scripts run from any directory: bash scripts/03_profile_raw.sh works from
# the project folder, and bash 03_profile_raw.sh works from inside scripts/.
PROJECT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Local folders on the cluster's master node: the compiled jar, the exported results, and
# the folder where the archive is downloaded and unpacked.
JAR="$PROJECT/kuairand.jar"
RESULTS="$PROJECT/results"
DOWNLOAD="$PROJECT/download"
mkdir -p "$RESULTS"

# The dataset on Zenodo and the MD5 checksum Zenodo publishes for the archive.
URL="https://zenodo.org/records/10439422/files/KuaiRand-1K.tar.gz?download=1"
MD5="6b0b9c8222d67fcd4c676218edca3f1f"
ARCHIVE="$DOWNLOAD/KuaiRand-1K.tar.gz"

# The three interaction logs this project uses (the two video feature tables are not used).
LOGS="log_standard_4_08_to_4_21_1k.csv log_standard_4_22_to_5_08_1k.csv log_random_4_22_to_5_08_1k.csv"

# HDFS folders. A path without a leading / is relative to the user's HDFS home folder, so
# kuairand/raw/logs means /user/<user>/kuairand/raw/logs.
#   raw/      the original files, unchanged (the "raw zone")
#   tmp/      stage-1 outputs of Jobs 1 and 3, deleted after use
#   profile/  the profiling results
#   clean/    the cleaned data that later steps of the project read
H=kuairand
RAW_LOGS=$H/raw/logs
RAW_FEATURES=$H/raw/features
TMP=$H/tmp
PROFILE=$H/profile
CLEAN=$H/clean/likes
