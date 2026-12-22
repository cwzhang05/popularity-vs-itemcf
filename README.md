# Popularity vs. ItemCF with Limited User History

**A baseline comparison across four domains.** This is an offline experiment on two basic methods, not a complete
recommender system.

Group project for Realtime and Big Data Analytics

Many users of a recommender system have only a few recorded interactions. This project asks how much history a user
needs before item-based collaborative filtering (ItemCF) beats simply recommending popular items. Four public datasets
are profiled and cleaned with Java MapReduce and evaluated under shared rules with MapReduce, Trino and Python.

- Final report: [PDF](docs/Final_Report.pdf) · [Word](docs/Final_Report.docx) · [Chinese translation](docs/Final_Report_zh.docx)
- [Project proposal](docs/Project_Proposal.docx)

## Contribution
-  Built the KuaiRand pipeline: ingestion, profiling and cleaning with Java MapReduce
-  Scaled the experiment from KuaiRand-1K to 27K (323M log records, 12,118 eligible users)
-  Added significance tests (paired t, Wilcoxon, McNemar, Holm correction) and recent-window analysis
-  Found that a one-day popularity window is 2.5× as accurate as a seven-day one

## Results

Recall@20 (top-20 lists, users with at least 10 training items). *h* is the number of known items per user. The last
two columns give the smallest tested *h* (1, 3, 5, 10) from which ItemCF is reliably better.

| Dataset | Eligible users | ItemCF h=1 | ItemCF h=10 | All-time popularity | Recent popularity | Beats all-time | Beats recent |
|---|---:|---:|---:|---:|---:|:---:|:---:|
| Amazon Video Games | 1,811 | 0.0038 | 0.0068 | 0.0103 | **0.0577** | never | never |
| KuaiRand-1K | 194 | 0.0019 | 0.0018 | 0.0045 | **0.0049** | never | never |
| KuaiRand-27K | 12,118 | 0.0008 | 0.0009 | 0.0012 | **0.0016** | never | never |
| Yelp | 19,213 | 0.0095 | **0.0197** | 0.0054 | 0.0066 | 1 | 1 |
| MovieLens 32M | 7,439 | 0.0495 | 0.0777 | 0.0418 | **0.0887** | 1 | never |

Bold marks the best of these three methods. On Yelp, popularity within the user's city is better still at every
history length. The recent window is 30 days, and 7 days for KuaiRand. ItemCF overtakes all-time popularity only on
the two datasets where few future items are new to the training catalog.

KuaiRand-27K and the KuaiRand signal experiments were run on a local machine with the same code, not on the cluster;
see [kuaiRand/README.md](kuaiRand/README.md).

## Repository layout

| Folder | Dataset | Contents |
|---|---|---|
| [`amazon_review/`](amazon_review) | Amazon Reviews 2023, Video Games | `code/cleaning-profiling`, `code/modeling-result`, `result`, `report` |
| [`kuaiRand/`](kuaiRand) | KuaiRand-1K and 27K | `ingestion` (profiling, cleaning), `code`, `result`, `report` |
| [`yelp/`](yelp) | Yelp Open Dataset | `code`, `result/profiling_cleaning`, `result/experiment`, `result/yelp_robustness_tests`, `report` |
| [`movielens/`](movielens) | MovieLens 32M | `code`, `result`, `report`, `docs/CHANGES.md` |
| [`docs/`](docs) | | final report and proposal |

`kuaiRand/ingestion/` has two versions of the same step: `v1_submitted` (used for the submitted ingestion report) and
`v2_rewritten`. Both produce the same 182,382 cleaned likes.

Names used in the final report that differ here: `code_and_results/` is `yelp/`, and `Yelp_Code_and_Results.pdf` is in
`yelp/report/`.

## Running the code

The code targets a Hadoop cluster with Trino (NYU Dataproc). Run each command from the repository root:

| Dataset | Command | Notes |
|---|---|---|
| Yelp | `bash yelp/code/scripts/run_all.sh` | first `export YELP_URL='<link to Yelp-JSON.zip>'` |
| MovieLens | `bash movielens/code/scripts/run_movielens.sh` | see [movielens/code/README.md](movielens/code/README.md) |
| KuaiRand, ingestion | `bash kuaiRand/ingestion/v2_rewritten/scripts/run_all.sh` | see [its README](kuaiRand/ingestion/v2_rewritten/README.md) |
| KuaiRand, experiment | `bash kuaiRand/code/scripts/run_kuairand.sh` | needs the cleaned likes of the ingestion step |
| Amazon | `compile.sh` and `run.sh` in `amazon_review/code/cleaning-profiling`, then `run.sh` in `amazon_review/code/modeling-result` | run inside each folder, after `mkdir -p classes` for `compile.sh`; the Trino address in `run.sh` must be changed to yours |

## Data

The raw datasets are not included, as their licenses require. Get them from the original sources:

- Amazon Reviews 2023: https://amazon-reviews-2023.github.io
- KuaiRand: https://kuairand.com
- Yelp Open Dataset: https://business.yelp.com/data/resources/open-dataset
- MovieLens 32M: https://grouplens.org/datasets/movielens/32m/
