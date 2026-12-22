#!/usr/bin/env bash
# Settings shared by every step of the MovieLens pipeline. Source it; do not run it directly:   source scripts/00_config.sh
# Edit BASE if your HDFS folder differs. Every setting can also be overridden on the command line (NAME=value bash ...).
set -o pipefail

# MovieLens 32M. Folders:
#   cluster disk:  ~/movielens/download (ml-32m.zip and its files)   the code folder (this project)
#   HDFS:          $BASE/raw/ratings.csv (input)   $BASE/profile   $BASE/cleaned   $BASE/cleanEpoch   $BASE/rec
export DATASET=${DATASET:-movielens}
export BASE=${BASE:-/user/$USER/movielens}
export DOWNLOAD=${DOWNLOAD:-$HOME/movielens/download}
export RAW_RATINGS=${RAW_RATINGS:-$BASE/raw/ratings.csv}   # ratings.csv of ml-32m, uploaded by scripts/01_ingest.sh
export PROFILE=${PROFILE:-$BASE/profile}                    # output of the profiling job (MovieLensProfiling)
export CLEANED=${CLEANED:-$BASE/cleaned}                    # output of the cleaning job (MovieLensCleaning): user, movie, date
export EPOCH=${EPOCH:-$BASE/cleanEpoch}                     # input of the experiment: user \t movie \t epoch seconds (ToEpoch)
export REC=${REC:-$BASE/rec}                                # every output of the experiment (scripts/05_recommend.sh)
# movies.csv on the cluster disk (titles and genres, used for genre groups and top_items.csv)
if [ -z "${MOVIES:-}" ]; then
  if [ -f "$HOME/movies.csv" ]; then MOVIES=$HOME/movies.csv; else MOVIES=$DOWNLOAD/ml-32m/movies.csv; fi
fi
export MOVIES
export OUT=$BASE

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PROJECT="$(cd "$HERE/.." && pwd)"
export JAR="$PROJECT/rec-mr.jar"                 # built by scripts/00_build.sh
export LOGS="$PROJECT/logs"
export RESULTS="$PROJECT/results"
mkdir -p "$LOGS" "$RESULTS"

need_jar() {
  [ -f "$JAR" ] || { echo "rec-mr.jar not found: run  bash scripts/00_build.sh  first"; return 1; }
}

# Run one MapReduce job and save its log (with counters) as logs/<name>.log:
#   job <name> <output folder> <class> [-D key=value]... <input>...
# A job whose output already finished (_SUCCESS present) is skipped, so rerunning a step only runs the jobs that
# are new or did not finish. An unfinished output is deleted first. REPLACE=1 reruns every job of the step.
# With CASCADE=1 (set by 05_recommend.sh, whose jobs feed each other), once one job has run, every later job of the
# step runs too, so no job is ever skipped on top of a fresher input.
should_run() {                     # should_run <name> <output folder>: returns 1 if the step can be skipped
  local name=$1 out=$2
  if [ "${REPLACE:-0}" != "1" ] && ! { [ "${CASCADE:-0}" = "1" ] && [ "${JOB_RAN:-0}" = "1" ]; } \
     && hdfs dfs -test -e "$out/_SUCCESS"; then
    echo "== $name: already done, skipped (output $out; rerun with REPLACE=1 to recreate it)"
    return 1
  fi
  hdfs dfs -rm -r -f -skipTrash "$out" "${out}_hist" > /dev/null 2>&1 || true
  echo "== $name: running"
  JOB_RAN=1
  return 0
}
job() {
  local name=$1 out=$2; shift 2
  should_run "$name" "$out" || return 0
  hadoop jar "$JAR" "$@" "$out" 2>&1 | tee "$LOGS/$name.log"
}

# Hadoop Streaming (the Python MapReduce jobs of the experiment): the jar's place differs between clusters.
streaming_jar() {
  local j d
  for j in ${STREAMING_JAR:-} "${HADOOP_HOME:-/nonexistent}"/share/hadoop/tools/lib/hadoop-streaming*.jar \
           /usr/lib/hadoop/hadoop-streaming*.jar /usr/lib/hadoop-mapreduce/hadoop-streaming*.jar \
           /usr/lib/hadoop/share/hadoop/tools/lib/hadoop-streaming*.jar \
           /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming*.jar; do
    [ -f "$j" ] && { echo "$j"; return 0; }
  done
  for d in $(hadoop classpath 2>/dev/null | tr ':' '\n' | sed 's#/\*$##; s#/[^/]*\.jar$##' | sort -u); do
    for j in "$d"/hadoop-streaming*.jar "$d"/../tools/lib/hadoop-streaming*.jar; do
      [ -f "$j" ] && { echo "$j"; return 0; }
    done
  done
  j=$(find /usr/lib /usr/local /opt -name 'hadoop-streaming*.jar' 2>/dev/null | grep -v -e sources -e tests | head -1)
  [ -n "$j" ] && { echo "$j"; return 0; }
  return 1
}

# Trino (step 5 of the experiment). scripts/trino_check.sh finds the settings once and saves them in ~/.rbda_trino.
[ -f "$HOME/.rbda_trino" ] && source "$HOME/.rbda_trino"
export TRINO_CATALOG=${TRINO_CATALOG:-hive}
export TRINO_SCHEMA=${TRINO_SCHEMA:-$(echo "$USER" | tr 'A-Z' 'a-z' | tr -c 'a-z0-9_\n' '_')}
trino_cli() {
  local c
  if [ -n "${TRINO:-}" ]; then echo "$TRINO"; return 0; fi
  for c in trino trino-cli presto presto-cli; do
    command -v "$c" > /dev/null 2>&1 && { echo "$c"; return 0; }
  done
  for c in /usr/lib/trino/bin/trino-cli /usr/lib/trino/bin/trino /opt/trino/bin/trino /usr/local/bin/trino; do
    [ -x "$c" ] && { echo "$c"; return 0; }
  done
  return 1
}
trino_sql() {                      # trino_sql <file.sql>: runs its statements; query results go to stdout as TSV
  local cli server=()
  cli=$(trino_cli) || { echo "ERROR: no Trino command found; run  bash scripts/trino_check.sh" >&2; return 1; }
  [ -n "${TRINO_SERVER:-}" ] && server=(--server "$TRINO_SERVER")
  $cli ${server[@]+"${server[@]}"} --catalog "$TRINO_CATALOG" --output-format TSV --file "$1"
}
hdfs_uri() {                       # /user/x/... -> hdfs://namenode/user/x/... (Trino needs the full address)
  case "$1" in
    *://*) echo "$1" ;;
    *) local fs; fs=$(hdfs getconf -confKey fs.defaultFS 2>/dev/null); echo "${fs%/}$1" ;;
  esac
}
