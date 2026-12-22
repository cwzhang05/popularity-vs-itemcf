# KuaiRand-1K: ingestion, profiling and cleaning with MapReduce

CSCI-GA.2436 Realtime and Big Data Analytics · Group 7

## How to run (NYU Dataproc master node)

```bash
# from this folder; first remove Windows line endings if the files were edited on Windows
sed -i 's/\r$//' scripts/*.sh
bash scripts/run_all.sh 2>&1 | tee run.log
```

`run_all.sh` runs the five steps below in order. Each step can also be run on its own.

| Step | Script | What it does |
|---|---|---|
| 1 | `scripts/01_ingest.sh` | download KuaiRand-1K from Zenodo, check the MD5, unpack the 3 logs + user table, copy them into HDFS, compare line counts |
| 2 | `scripts/02_build.sh` | compile `src/*.java` into `kuairand.jar` |
| 3 | `scripts/03_profile_raw.sh` | Job 1 (column profile) and Job 3 (users / videos / duplicates) on the raw logs |
| 4 | `scripts/04_clean.sh` | Job 2 (cleaning), then Job 3 on the cleaned likes |
| 5 | `scripts/05_collect_results.sh` | copy results and snippets from HDFS into `results/` |

`scripts/00_config.sh` holds the shared settings (paths, URL, checksum) and is read by every script.

## The MapReduce jobs (src/)

| Job | Classes | Course pattern |
|---|---|---|
| Job 1 ColumnProfile | `ColumnProfileDriver`, `ColumnValueMapper`, `SumReducer`, `ColumnSummaryMapper`, `ColumnSummaryReducer` | word count + combiner; counters; numerical summarization (median / std, Method 2) |
| Job 2 Clean | `CleanDriver`, `CleanMapper`, `CleanReducer` | filtering + distinct; one counter per rule |
| Job 3 EntityProfile | `EntityProfileDriver`, `EntityCountMapper`, `EntityCountCombiner`, `EntityCountReducer`, `HistogramMapper`, `HistogramReducer` | word count over several key types; min/max combiner; numerical summarization |
| shared | `KuaiRandSchema`, `CountTableStats` | column positions and parsing; statistics from a count table |

Output of Job 2 (`kuairand/clean/likes` in HDFS): `user_id,item_id,timestamp` (Unix seconds), no header.

## Folders

- `results/`: job outputs, counter tables and data snippets (the report is built from these files)
- `report/`: the English report (`.docx`, `.pdf`), the Chinese report (`_zh.docx`) and the figure script
