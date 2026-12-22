# MovieLens 32M: ItemCF vs. popularity with limited user history

Code for the MovieLens part of the Group 7 project (CSCI-GA.2436).
It runs on NYU Dataproc. The experiment follows the team's shared method: the same split, the same eligible users,
h = 1, 3, 5 and 10, top-20 lists, and Recall@20 and NDCG@20 with paired bootstrap intervals.

## Layout

```
java/src/movielens/   MovieLensProfiling.java   step 2: profiling (validity, distributions, activity, duplicates)
                      MovieLensCleaning.java    step 2: cleaning (valid records, rating >= 4.0, no duplicate events)
                      ToEpoch.java              step 2: UTC date -> Unix seconds, the experiment's input format
java/src/rec/         CutoffJob, UserJob, PopularityJob, SimilarityJob   steps 3-4 (MapReduce)
trino/                create_tables.sql, select_users.sql                step 5 (eligible users, histories, targets)
python/               join_*, recommend_*, reclib, render_sql            step 6 (Hadoop Streaming)
                      evaluate.py                                        step 7 (metrics, intervals, CSV files)
                      movielens_genres.py                                genre groups and titles from movies.csv
scripts/              00_config.sh   settings and HDFS folders          00_build.sh   builds rec-mr.jar
                      01_ingest.sh   step 1                              02_profile_clean.sh   step 2
                      05_recommend.sh   steps 3-6                        06_collect_rec.sh     step 7
                      trino_check.sh    finds the Trino settings once    run_movielens.sh      all steps
```

## Folders (defaults in `scripts/00_config.sh`)

| What | Where |
|---|---|
| Raw ratings | `/user/$USER/movielens/raw/ratings.csv` (HDFS) |
| Profiling output | `/user/$USER/movielens/profile` |
| Cleaned ratings (user, movie, date) | `/user/$USER/movielens/cleaned` |
| Experiment input (user, movie, epoch seconds) | `/user/$USER/movielens/cleanEpoch` |
| Experiment outputs | `/user/$USER/movielens/rec` |
| movies.csv | `~/movies.csv`, or `~/movielens/download/ml-32m/movies.csv` |
| Result CSV files | `results/rec_movielens/` in this folder |

Any of them can be changed on the command line, e.g. `RAW_RATINGS=/user/$USER/movielens/ratings.csv bash scripts/02_profile_clean.sh`.

## Running

```bash
bash scripts/00_build.sh          # once: compiles all Java jobs into rec-mr.jar
bash scripts/01_ingest.sh         # 1. download ml-32m.zip, check it, upload ratings.csv to HDFS
bash scripts/02_profile_clean.sh  # 2. profiling, cleaning, timestamps to epoch seconds
bash scripts/trino_check.sh       # once: finds the Trino settings
bash scripts/05_recommend.sh      # 3-6. split, popularity and ItemCF, eligible users, top-20 lists
bash scripts/06_collect_rec.sh    # 7. metrics, bootstrap intervals, six CSV files
```

Or all at once: `nohup bash scripts/run_movielens.sh > run_movielens.log 2>&1 &`.
Every step skips jobs whose output already finished (`_SUCCESS` in HDFS); `REPLACE=1` runs them again.

## Results

`results/rec_movielens/` holds `metrics.csv`, `improvement.csv`, `switchover.csv`, `segments.csv`,
`dataset_stats.csv` and `top_items.csv` (with movie titles and the assigned genre). They have the same columns as
the other datasets' files, so they can be stacked in Tableau.

## Data

MovieLens 32M, GroupLens Research (https://grouplens.org/datasets/movielens/32m/); cite Harper and Konstan (2015).
The raw data is not included here, as its licence requires.
