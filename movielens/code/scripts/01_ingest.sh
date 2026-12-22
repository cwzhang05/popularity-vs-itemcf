#!/usr/bin/env bash
# Step 1 - Ingestion (MovieLens 32M): download ml-32m.zip from GroupLens, check it, unpack it on the
# cluster disk and upload ratings.csv to HDFS. movies.csv stays on the cluster disk ($MOVIES), where steps 6 and 7
# read the titles and genres.
#   bash scripts/01_ingest.sh
# Already downloaded or uploaded files are kept; REPLACE=1 uploads ratings.csv again.
source "$(dirname "$0")/00_config.sh"
set -eu

URL=${URL:-https://files.grouplens.org/datasets/movielens/ml-32m.zip}
mkdir -p "$DOWNLOAD"
cd "$DOWNLOAD"
if [ ! -f ml-32m.zip ]; then
  echo "== downloading $URL"
  wget -q --show-progress "$URL" -O ml-32m.zip.part || curl -L -o ml-32m.zip.part "$URL"
  mv ml-32m.zip.part ml-32m.zip
fi
if wget -q "$URL.md5" -O ml-32m.zip.md5 2>/dev/null || curl -fsL -o ml-32m.zip.md5 "$URL.md5"; then
  want=$(awk '{print $1}' ml-32m.zip.md5); have=$(md5sum ml-32m.zip | cut -c1-32)
  [ "$want" = "$have" ] && echo "== checksum ok ($have)" || { echo "ERROR: checksum mismatch ($have, expected $want)"; exit 1; }
fi
unzip -o -q ml-32m.zip
ls -l ml-32m/
echo "== lines in ratings.csv (with header): $(wc -l < ml-32m/ratings.csv)"

if [ "${REPLACE:-0}" = "1" ] || ! hdfs dfs -test -e "$RAW_RATINGS"; then
  hdfs dfs -mkdir -p "$(dirname "$RAW_RATINGS")"
  hdfs dfs -put -f ml-32m/ratings.csv "$RAW_RATINGS"
fi
hdfs dfs -ls "$RAW_RATINGS"
echo "movies.csv for steps 6-7: $MOVIES"
echo "Next: bash scripts/00_build.sh (once), then bash scripts/02_profile_clean.sh"
