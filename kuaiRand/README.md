# KuaiRand (1K and 27K): recommendation experiment (steps 3–7 of the team proposal)

CSCI-GA.2436 Realtime and Big Data Analytics · Group 7

Steps 1–2 (profiling and cleaning with MapReduce) are in `ingestion/v1_submitted` (job KuaiRandClean, output
`/user/<you>/kuairand/clean/likes`; the rewritten `ingestion/v2_rewritten` writes the same 182,382 likes). This folder holds
steps 3–7, run with the team's shared code (the same Java, Trino and Python files as Yelp and MovieLens), plus:

- preparing the input (comma → tab, map-only job);
- classical significance tests and power (paired t-test, Wilcoxon, sign test, McNemar, Holm);
- three exploratory analyses: the length of the recent-popularity window, denser positive signals (long views,
  clicks), and how fast videos go out of fashion;
- the same experiment on the full KuaiRand-27K (5.35 million likes, 12,118 eligible users), with 7- and 1-day windows;
- a side-by-side view of the four datasets, read from the other datasets' result folders.

The report is written as a short research paper (abstract, related work, method, results, discussion with the
answers to the proposal's questions, references, appendices).

## Folders

| Folder | Content |
|---|---|
| `code/` | the code to run on the cluster (see below) |
| `result/` | the team's six CSV files (`metrics`, `improvement`, `switchover`, `segments`, `dataset_stats`, `top_items`) and `significance.csv`, `recent_window.csv`, `other_signals.csv`, `item_freshness.csv`, `cross_dataset.csv`, `k27_vs_1k.csv`; full result sets of the extra runs in `recent_window/`, `other_signals/` and `k27/` (KuaiRand-27K: `rec_kuairand27k/`, `rec_kuairand27k_recent1d/`, `item_freshness.csv`) |
| `report/` | `KuaiRand_Results_Report.docx` (paper, English, for the team), `KuaiRand_Results_Report_zh.docx` (Chinese), the figures (incl. `fig_k27_*`), `make_figures.py` and `cross_dataset.py` |

## How to run (NYU Dataproc master node)

Needs in HDFS the cleaned likes of the ingestion step (`/user/<you>/kuairand/clean/likes`, or `CLEAN_LIKES=...`) and,
for `08_other_signals.sh` only, the raw logs (`/user/<you>/kuairand/raw/logs`, or `RAW_LOGS=...`).

```bash
cd code
sed -i 's/\r$//' scripts/*.sh                                   # only if the files were edited on Windows
bash scripts/run_kuairand.sh 2>&1 | tee run_kuairand.log        # build, prepare, Trino check, steps 3-7, tests
bash scripts/07_recent_window.sh 2>&1 | tee run_window.log      # extra: windows of 1, 3 and 14 days
bash scripts/08_other_signals.sh 2>&1 | tee run_signals.log     # extra: long views and clicks (3-4 million lines)
bash scripts/10_kuairand_27k.sh 2>&1 | tee run_27k.log         # extra: KuaiRand-27K (streams 9.9 GB from Zenodo into HDFS), 7- and 1-day windows
bash scripts/09_tests.sh                                        # tests and freshness for every finished run
```

The CSV files appear in `code/results/rec_kuairand/` (main run), `code/results/rec_kuairand_recent<d>d/`,
`code/results/rec_kuairand_<signal>/`, `code/results/rec_kuairand27k*/` and `code/results/*.csv`.

| Script | Step | What it does |
|---|---|---|
| `scripts/00_config.sh` | – | shared settings; only the HDFS paths differ from the team's copy |
| `scripts/00_build.sh` | – | compiles `java/src/rec/*.java` into `rec-mr.jar` |
| `scripts/04_prepare_input.sh` | prep | map-only Hadoop Streaming job (`python/to_tsv.py`): `user,video,seconds` → `user \t video \t seconds` |
| `scripts/trino_check.sh` | 5 | finds the Trino server and checks that Trino can read the prepared input |
| `scripts/05_recommend.sh` | 3–6 | MapReduce jobs R1–R4 (Java), Trino query (step 5), Python MapReduce jobs R6a–R6b |
| `scripts/06_collect_rec.sh` | 7 | copies the outputs from HDFS and runs `python/evaluate.py` |
| `scripts/07_recent_window.sh` | extra | the same experiment with recent windows of 1, 3, 14 days; `python/recent_window_summary.py` |
| `scripts/08_other_signals.sh` | extra | long views / clicks from the raw logs (Hadoop Streaming, `python/signal_map.py`, `signal_reduce.py`), then steps 3–7; `python/other_signals_summary.py` |
| `scripts/10_kuairand_27k.sh` | extra | KuaiRand-27K: archive streamed into HDFS (logs only, gzip, MD5 checked), likes cleaned with `signal_map.py` (`SIGNAL=is_like`), then 05 and 06 with 7-day and 1-day windows, then 09 |
| `scripts/09_tests.sh` | 7+ | `python/significance.py` for every finished run, `python/item_freshness.py` (1K, and 27K once it has run) |
| `scripts/run_kuairand.sh` | all | build, prepare, check, 05, 06, 09 with `DATASET=kuairand RECENT_DAYS=7 TIME_UNIT=s` |

`TIME_UNIT=s` is correct for KuaiRand: the cleaned likes are in seconds. (The Yelp report and the comment at the top
of the shared `05_recommend.sh` say `ms`; with `ms` every time would fall in January 1970.)

## Where the numbers in `result/` come from

**On NYU Dataproc (the proposal's experiments).** The KuaiRand-1K main run (`scripts/run_kuairand.sh`), the windows
of 1, 3 and 14 days (`scripts/07_recent_window.sh`) and the tests (`scripts/09_tests.sh`) were run on the cluster
from this `code/` folder: input and outputs in HDFS (`/user/<you>/rbda_project/kuairand`), MapReduce on Hadoop 3.3.6,
step 5 on Trino (Hive catalog), Python 3.11. The files in `result/` (main run), `result/recent_window/`,
`result/recent_window.csv` and `result/item_freshness.csv` are identical to the cluster's (all 30 CSV files have the
same MD5 checksums).

**Locally (extensions beyond the proposal).** The signal experiments (`result/other_signals/`) and KuaiRand-27K
(`result/k27/`) were computed on a local machine with the same code: the Java classes with a local stand-in of the
Hadoop API, the Python MapReduce jobs as `map | sort | reduce`, and the Trino query replaced by a Python program
applying the same rules. On the 1K experiments this local pipeline gives byte-identical files to the cluster.
KuaiRand-27K was downloaded from Zenodo (MD5 checked) and its likes were streamed from the archive through the same
`signal_map.py` / `signal_reduce.py` rules (323,464,449 log lines read, which equals the published interaction counts
plus five headers); for the large runs the similarity step computed only the neighbour lists that step 6 reads
(identical results on the 1K runs). `scripts/08_other_signals.sh` and `scripts/10_kuairand_27k.sh` run the same on
the cluster but have not been run there.

**Checks.** An independent re-implementation of steps 3–6 gives the same means (largest difference 4e-7); the p values
of `significance.py` match SciPy; `signal_map.py` with the like flag reproduces the 182,382 cleaned likes line for
line. See the report, Appendix B. `cross_dataset.csv` is read from `../amazon_review/result`, `../movielens/result`,
`../yelp/result/experiment` and `result/k27/rec_kuairand27k`; `k27_vs_1k.csv` is written by `code/python/other_signals_summary.py`
from the 1K and 27K result folders.
