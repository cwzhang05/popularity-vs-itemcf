"""Cross-dataset view of the four result sets in this repository, plus KuaiRand-27K (the proposal's last step: "compare trends across
datasets"). Reads only the four datasets' result CSV files; nothing is recomputed.

    python cross_dataset.py <repository root> <output csv> <figure folder>

Output: one row per dataset with its size, the share of test items outside the training catalog, Recall@20 of the
three methods, the ratios ItemCF / all-time popularity and recent / all-time popularity, ItemCF's fallback share at
h = 1, and the switch-over points on Recall@20; and fig_cross_dataset_<en|zh>.png (ItemCF Recall@20 relative to each
baseline, by h). Ratios are used because the proposal compares ItemCF's improvement within a dataset, not absolute
scores across datasets.
"""
import csv
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SOURCES = [("amazon", "amazon_review/result", "Amazon (Video Games)", "Amazon（电子游戏）"),
           ("movielens", "movielens/result", "MovieLens 32M", "MovieLens 32M"),
           ("yelp", "yelp/result/experiment", "Yelp", "Yelp"),
           ("kuairand", "kuaiRand/result", "KuaiRand-1K", "KuaiRand-1K"),
           ("kuairand27k", "kuaiRand/result/k27/rec_kuairand27k", "KuaiRand-27K", "KuaiRand-27K")]
COLOURS = {"amazon": "#E69F00", "movielens": "#009E73", "yelp": "#0072B2", "kuairand": "#CC79A7", "kuairand27k": "#CC79A7"}
MARKERS = {"amazon": "s", "movielens": "^", "yelp": "o", "kuairand": "D", "kuairand27k": "v"}
STYLES = {"kuairand27k": "--"}             # same colour as KuaiRand-1K: the same users' population
HS = [1, 3, 5, 10]


def read(path):
    with open(path, encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def main():
    root, out_csv, fig_dir = sys.argv[1], sys.argv[2], sys.argv[3]
    rows, curves = [], {}
    for key, folder, _, _ in SOURCES:
        d = os.path.join(root, folder)
        stats = {r["statistic"]: r["value"] for r in read(os.path.join(d, "dataset_stats.csv"))}
        m = {(int(r["h"]), r["method"]): r for r in read(os.path.join(d, "metrics.csv"))}
        sw = {(r["baseline"], r["metric"]): r["switchover_h"] for r in read(os.path.join(d, "switchover.csv"))}
        rec = {k: float(v["recall_at_20"]) for k, v in m.items()}
        pa, pr = rec[(1, "pop_all")], rec[(1, "pop_recent")]
        icf = [rec[(h, "itemcf")] for h in HS]
        curves[key] = ([x / pa for x in icf], [x / pr for x in icf])
        rows.append({
            "dataset": key, "interactions": stats.get("interactions", ""), "users_eligible": stats["users_eligible"],
            "train_items": stats["train_items"], "gini_item_popularity": stats.get("gini_item_popularity", ""),
            "out_of_catalog_share": "%.4f" % float(stats["out_of_catalog_share"]),
            "recent_window_days": stats.get("recent_window_days", ""),
            "recall_pop_all": "%.4f" % pa, "recall_pop_recent": "%.4f" % pr,
            "recall_itemcf_h1": "%.4f" % icf[0], "recall_itemcf_h10": "%.4f" % icf[3],
            "recall_itemcf_best": "%.4f" % max(icf), "best_h": HS[icf.index(max(icf))],
            "ratio_recent_to_all": "%.2f" % (pr / pa),
            "ratio_itemcf_best_to_all": "%.2f" % (max(icf) / pa),
            "ratio_itemcf_best_to_recent": "%.2f" % (max(icf) / pr),
            "itemcf_fallback_slot_share_h1": "%.4f" % float(m[(1, "itemcf")]["fallback_slot_share"]),
            "switchover_vs_pop_all_recall": sw[("pop_all", "recall")].replace("never", "none"),
            "switchover_vs_pop_recent_recall": sw[("pop_recent", "recall")].replace("never", "none"),
            "source": folder + "/",
        })
    with open(out_csv, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    for lang in ("en", "zh"):
        if lang == "zh":
            plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
        plt.rcParams["axes.unicode_minus"] = False
        titles = (("ItemCF vs all-time popularity", "ItemCF vs recent popularity") if lang == "en"
                  else ("ItemCF 与全时段热门之比", "ItemCF 与近期热门之比"))
        ylab = "ItemCF Recall@20 / baseline Recall@20" if lang == "en" else "ItemCF 的 Recall@20 ÷ 基线的 Recall@20"
        xlab = "history length h" if lang == "en" else "历史长度 h"
        fig, axes = plt.subplots(1, 2, figsize=(7.6, 3.4), dpi=200, sharey=True)
        for p, ax in enumerate(axes):
            for key, _, en, zh in SOURCES:
                ys = curves[key][p]
                ax.plot(HS, ys, color=COLOURS[key], marker=MARKERS[key], linewidth=2, markersize=5,
                        linestyle=STYLES.get(key, "-"),
                        label=en if lang == "en" else zh)
            ax.axhline(1.0, color="#555555", linewidth=1, linestyle="--")
            ax.set_yscale("log")
            ax.set_yticks([0.1, 0.25, 0.5, 1, 2, 4])
            ax.set_yticklabels(["0.1", "0.25", "0.5", "1", "2", "4"])
            ax.minorticks_off()
            ax.set_xticks(HS)
            ax.set_title(titles[p], fontsize=9)
            ax.set_xlabel(xlab, fontsize=8)
            ax.tick_params(labelsize=8)
            for s in ("top", "right"):
                ax.spines[s].set_visible(False)
            ax.grid(axis="y", color="#dddddd", linewidth=0.8)
            ax.set_axisbelow(True)
        axes[0].set_ylabel(ylab, fontsize=8)
        axes[1].tick_params(labelleft=True)   # same ratio scale in both panels; repeat the labels to make that plain
        axes[0].text(10.3, 1.0, "= 1" if lang == "en" else "持平", fontsize=7, va="bottom", ha="right", color="#555555")
        handles, labels = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels, loc="lower center", ncol=5, fontsize=8, frameon=False)
        fig.tight_layout(rect=(0, 0.08, 1, 1))
        fig.savefig(os.path.join(fig_dir, "fig_cross_dataset_%s.png" % lang))
        plt.close(fig)
    print("written", out_csv)


if __name__ == "__main__":
    main()
