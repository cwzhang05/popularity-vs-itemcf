#!/bin/bash
# KuaiRand-1K: download, HDFS ingestion, MapReduce profiling and cleaning.
# This one script contains every shell command of the pipeline. It is split into three
# functions so that each step can be re-run on its own:
#   ingest  = download the archive, verify it, extract the logs, copy them into HDFS
#   build   = compile the Java MapReduce code into kuairand.jar
#   profile = run the MapReduce jobs and copy their results out of HDFS
# Run it on the NYU Dataproc master node from the directory that holds src/ (e.g. ~/kuairand).
#   bash run_kuairand.sh            # all steps
#   bash run_kuairand.sh ingest     # only download + ingestion
#   bash run_kuairand.sh build      # only compile the jar
#   bash run_kuairand.sh profile    # only the MapReduce jobs + result export
set -euo pipefail                       # stop at the first failing command

STEP="${1:-all}"                        # which step to run (default: all)
WORK="$(pwd)"                           # local working directory on the master node
ARCHIVE="$WORK/KuaiRand-1K.tar.gz"      # local path of the downloaded archive
URL="https://zenodo.org/records/10439422/files/KuaiRand-1K.tar.gz?download=1"
MD5="6b0b9c8222d67fcd4c676218edca3f1f"  # checksum published on Zenodo
H=kuairand                              # HDFS base, relative to /user/$USER
LOGS="log_standard_4_08_to_4_21_1k.csv log_standard_4_22_to_5_08_1k.csv log_random_4_22_to_5_08_1k.csv"

ingest() {
  # 1. Download the official archive from Zenodo (1.1 GB) and verify its checksum.
  #    -c resumes a partial download, so a second run does not download again.
  wget -c -q --show-progress -O "$ARCHIVE" "$URL"
  echo "$MD5  $ARCHIVE" | md5sum -c -   # prints "OK", or stops the script on a mismatch

  # 2. Extract only the files this step uses (interaction logs + user features, ~850 MB);
  #    the two video feature tables (3.5 GB) are not needed.
  tar -xzf "$ARCHIVE" -C "$WORK" KuaiRand-1K/data/user_features_1k.csv \
      $(for f in $LOGS; do echo "KuaiRand-1K/data/$f"; done)
  wc -l "$WORK"/KuaiRand-1K/data/*.csv  # line counts, to compare with the documented sizes

  # 3. Load into HDFS (raw zone, unchanged files).
  hdfs dfs -mkdir -p $H/raw/logs $H/raw/features            # create the raw-zone directories
  for f in $LOGS; do
    hdfs dfs -put -f "$WORK/KuaiRand-1K/data/$f" $H/raw/logs/  # copy each log (overwrite)
  done
  hdfs dfs -put -f "$WORK/KuaiRand-1K/data/user_features_1k.csv" $H/raw/features/
  hdfs dfs -ls -h $H/raw/logs $H/raw/features               # list what is now in HDFS
  hdfs dfs -du -s -h $H/raw                                 # total size of the raw zone

  # local copies are no longer needed once the data is in HDFS
  rm -rf "$WORK/KuaiRand-1K"
}

build() {
  # 4. Compile against the cluster's Hadoop jars and package one jar with all jobs.
  rm -rf build && mkdir -p build/classes                    # start from a clean build directory
  javac -classpath "$(yarn classpath)" -d build/classes src/*.java   # compile the 4 classes
  jar -cvf kuairand.jar -C build/classes . > /dev/null      # package them into kuairand.jar
  ls -l kuairand.jar                                        # show that the jar exists
}

profile() {
  mkdir -p results                      # local folder for the exported results

  # 5. Column profile of the raw logs (all 19 columns).
  hadoop jar kuairand.jar KuaiRandProfile $H/raw/logs $H/profile/columns_raw

  # 6. Users / items / history lengths / duplicates / time range BEFORE cleaning.
  #    Arguments: input, work dir for the intermediate stage-1 output, final output.
  hadoop jar kuairand.jar KuaiRandEntityProfile \
      $H/raw/logs $H/tmp/entity_raw $H/profile/entity_raw

  # 7. Cleaning: keep valid positive (is_like = 1) events, dedupe, standardize.
  #    One reducer gives a single output file sorted by the event key.
  hadoop jar kuairand.jar KuaiRandClean -D mapreduce.job.reduces=1 \
      $H/raw/logs $H/clean/likes

  # 8. Same profile AFTER cleaning (same code, reads the 3-column cleaned format).
  hadoop jar kuairand.jar KuaiRandEntityProfile \
      $H/clean/likes $H/tmp/entity_clean $H/profile/entity_clean

  # 9. Export results and data snippets for the report.
  hdfs dfs -cat $H/profile/columns_raw/part-r-*     > results/columns_raw.txt          # Job 1 output
  hdfs dfs -cat $H/profile/columns_raw/_counters.txt > results/columns_raw_counters.txt # Job 1 counters
  hdfs dfs -cat $H/profile/entity_raw/part-r-* $H/profile/entity_raw/_summary.txt \
      > results/entity_raw.txt                                                         # Job 3, before
  hdfs dfs -cat $H/profile/entity_clean/part-r-* $H/profile/entity_clean/_summary.txt \
      > results/entity_clean.txt                                                       # Job 3, after
  hdfs dfs -cat $H/clean/likes/_counters.txt > results/clean_counters.txt              # Job 2 counters
  # first 20 raw rows (+ header) and first 20 cleaned rows; "|| true" ignores the
  # broken-pipe status that head causes when it stops reading early
  hdfs dfs -cat $H/raw/logs/log_standard_4_22_to_5_08_1k.csv | head -n 21 > results/snippet_raw.csv || true
  hdfs dfs -cat $H/clean/likes/part-r-00000 | head -n 20 > results/snippet_clean.csv || true
  hdfs dfs -ls -h $H/clean/likes                       # size of the cleaned output
  hdfs dfs -du -s -h $H/raw $H/clean $H/profile        # size of each HDFS zone

  # intermediate stage-1 outputs are not needed any more
  hdfs dfs -rm -r -f -skipTrash $H/tmp
}

# run the requested step(s)
case "$STEP" in
  ingest)  ingest ;;
  build)   build ;;
  profile) profile ;;
  all)     ingest; build; profile ;;
  *) echo "unknown step: $STEP"; exit 1 ;;
esac
