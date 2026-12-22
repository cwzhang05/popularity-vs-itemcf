#!/usr/bin/env bash
# Step 3 - Ingestion: get the Yelp Open Dataset into HDFS and verify it.
#
# Yelp requires accepting its Dataset Terms of Use in a browser first (business.yelp.com/data/resources/open-dataset).
#   A) If the cluster can reach the internet: copy the download link Yelp shows, then
#        export YELP_URL='<link>' && bash scripts/01_ingest.sh
#   B) Otherwise: upload the downloaded archive (e.g. Yelp-JSON.zip) with the terminal's upload button, move it to
#        ~/rbda_project/yelp_download/   and run   bash scripts/01_ingest.sh
# Four files are loaded: reviews and businesses (the interactions and their businesses), tips and check-ins (extra
# signals for the experiment). They are streamed out of the archive straight into HDFS, so the 9 GB of extracted
# JSON never has to fit on the node's local disk. Files already in HDFS are skipped, and when all four are there
# nothing is downloaded (REPLACE=1 loads them again).
source "$(dirname "$0")/00_config.sh"
set -eu

NEED=""
for n in review business tip checkin; do
  var="RAW_$(echo "$n" | tr a-z A-Z)"
  if [ "${REPLACE:-0}" = "1" ] || ! hdfs dfs -test -e "${!var}"; then NEED="$NEED $n"; fi
done
ARCHIVE=""
if [ -z "$NEED" ]; then
echo "All four files are already in HDFS: nothing to download (REPLACE=1 loads them again)."
else
echo "Files to load:$NEED"

mkdir -p "$DOWNLOAD" && cd "$DOWNLOAD"
df -h . | tail -1                                         # the archive alone is about 4.3 GB
if [ -n "${YELP_URL:-}" ]; then
  # Compare with the file's size on Yelp's server: reuse a complete download, resume a partial one,
  # so an interrupted download (Ctrl+C, dropped connection) never starts again from zero.
  REMOTE=$(curl -sIL --max-time 30 "$YELP_URL" | tr -d '\r' | awk 'tolower($1)=="content-length:" {n=$2} END {print n}')
  LOCAL=0; [ -f yelp_archive ] && LOCAL=$(stat -c %s yelp_archive)
  if [ -n "$REMOTE" ] && [ "$LOCAL" = "$REMOTE" ]; then
    echo "Already downloaded ($REMOTE bytes): reusing $DOWNLOAD/yelp_archive"
  elif [ -n "$REMOTE" ] && [ "$LOCAL" -gt 0 ] && [ "$LOCAL" -lt "$REMOTE" ]; then
    echo "Resuming the earlier download at $LOCAL of $REMOTE bytes"
    curl -fL --retry 5 -C - -o yelp_archive "$YELP_URL"
  else
    curl -fL --retry 5 -o yelp_archive "$YELP_URL"
  fi
  if [ -n "$REMOTE" ] && [ "$(stat -c %s yelp_archive)" != "$REMOTE" ]; then
    echo "ERROR: the download is incomplete ($(stat -c %s yelp_archive) of $REMOTE bytes). Rerun this script to resume."
    exit 1
  fi
fi
ARCHIVE=$(ls -S | head -1)                                # largest file in the folder = the archive
echo "Archive: $ARCHIVE  ($(du -h "$ARCHIVE" | cut -f1)),  type: $(file -b "$ARCHIVE")"

# A link that only works inside a browser session returns a small web page instead of the dataset: stop clearly.
case "$(file -b "$ARCHIVE")" in
  Zip*|*tar*|gzip*) ;;
  *) echo "ERROR: $ARCHIVE is not the dataset archive (it is: $(file -b "$ARCHIVE" | cut -c1-60))."
     echo "The link has probably expired or needs your browser session. Get a fresh link from Yelp's page and"
     echo "rerun, or use option B (download on your laptop, upload the zip to ~/rbda_project/yelp_download/)."
     rm -f yelp_archive
     exit 1 ;;
esac
[ "$(stat -c %s "$ARCHIVE")" -lt 1000000000 ] && echo "WARNING: the archive is smaller than 1 GB; the full dataset is about 4.3 GB."

# Work out the archive layout once. Yelp's zip (Jan 2025) holds "Yelp JSON/yelp_dataset.tar", which is really a
# gzip-compressed tar, plus Mac helper files (__MACOSX/, ._*) that must be ignored.
NOT_MAC='(^|/)(__MACOSX/|\._)'
tar_flags() {                                             # compression from the first bytes, not from the name
  case "$1" in
    1f8b*) echo "-xzOf" ;;                                # gzip
    425a*) echo "-xjOf" ;;                                # bzip2
    fd37*) echo "-xJOf" ;;                                # xz
    *)     echo "-xOf" ;;                                 # plain tar
  esac
}
case "$(file -b "$ARCHIVE")" in
  Zip*)
    INNER=$(unzip -Z1 "$ARCHIVE" | grep -Ev "$NOT_MAC" | grep -E '\.(tar|tar\.gz|tgz)$' | head -1 || true)
    if [ -n "$INNER" ]; then
      MAGIC=$( { unzip -p "$ARCHIVE" "$INNER" 2>/dev/null | head -c 4 | od -An -tx1 | tr -d ' \n'; } || true)
      KIND=zip-tar; TARF=$(tar_flags "$MAGIC")
      echo "Inside the zip: $INNER (first bytes $MAGIC, tar options $TARF)"
    else
      KIND=zip-json; echo "Inside the zip: JSON files directly"
    fi ;;
  gzip*) KIND=file-tar; TARF=-xzOf ;;
  *)     KIND=file-tar; TARF=-xOf ;;
esac

extract() {                                               # $1 = file name inside the archive -> its bytes on stdout
  case "$KIND" in
    zip-tar)  unzip -p "$ARCHIVE" "$INNER" | tar "$TARF" - --wildcards --exclude='._*' "*$1" ;;
    zip-json) MEMBER=$(unzip -Z1 "$ARCHIVE" | grep -Ev "$NOT_MAC" | grep -E "(^|/)$1\$" | head -1 || true)
              [ -n "$MEMBER" ] && unzip -p "$ARCHIVE" "$MEMBER" ;;
    file-tar) tar "$TARF" "$ARCHIVE" --wildcards --exclude='._*' "*$1" ;;
  esac
}

put_member() {                                            # $1 = file name inside the archive, $2 = HDFS path
  if ! extract "$1" | hdfs dfs -put -f - "$2" || [ "$(hdfs dfs -du -s "$2" | awk '{print $1}')" = "0" ]; then
    echo "ERROR: could not extract $1 from $ARCHIVE. The archive contains:"
    { unzip -l "$ARCHIVE" 2>/dev/null || tar -tvf "$ARCHIVE"; } | head -20 || true
    exit 1
  fi
}

for n in $NEED; do
  var="RAW_$(echo "$n" | tr a-z A-Z)"
  hdfs dfs -mkdir -p "$(dirname "${!var}")"
  put_member "yelp_academic_dataset_$n.json" "${!var}"
done
hdfs dfs -chmod -R 700 "$BASE"                            # private: Yelp's terms forbid redistribution
fi

# Verification: sizes, line counts, and complete first/last records (a truncated copy fails here).
# The same lines are saved to results/ingest_check.txt for the report.
# (hdfs dfs -cat stops with an error once head has its line; "|| true" keeps that from ending the script)
first=$(hdfs dfs -cat "$RAW_REVIEW" 2>/dev/null | head -1 || true)
last=$(hdfs dfs -cat "$RAW_REVIEW" | tail -1)            # not -tail: it returns only 1 KB, less than a long review
{
  if [ -n "$ARCHIVE" ]; then echo "archive_size=$(du -h "$ARCHIVE" | cut -f1)"; fi
  echo "review_bytes=$(hdfs dfs -du -s "$RAW_REVIEW" | awk '{print $1}')"
  echo "business_bytes=$(hdfs dfs -du -s "$RAW_BUSINESS" | awk '{print $1}')"
  echo "review_lines=$(hdfs dfs -cat "$RAW_REVIEW" | wc -l)"
  echo "business_lines=$(hdfs dfs -cat "$RAW_BUSINESS" | wc -l)"
  echo "tip_bytes=$(hdfs dfs -du -s "$RAW_TIP" | awk '{print $1}')"
  echo "checkin_bytes=$(hdfs dfs -du -s "$RAW_CHECKIN" | awk '{print $1}')"
  echo "tip_lines=$(hdfs dfs -cat "$RAW_TIP" | wc -l)"
  echo "checkin_lines=$(hdfs dfs -cat "$RAW_CHECKIN" | wc -l)"
  case "$first" in '{"review_id":'*'}') echo "first_review_line=complete JSON";; *) echo "first_review_line=INCOMPLETE";; esac
  case "$last"  in '{"review_id":'*'}') echo "last_review_line=complete JSON";;  *) echo "last_review_line=INCOMPLETE";;  esac
} | tee "$RESULTS/ingest_check.txt"
echo "Expected: both lines 'complete JSON'. The 2022 release has review_lines=6990280, business_lines=150346,"
echo "tip_lines=908915, checkin_lines=131930;"
echo "the January 2025 zip may differ slightly, which is fine. INCOMPLETE means the download was cut off."
echo "Ingestion verified. After this, you may delete the local archive:  rm -r $DOWNLOAD"
