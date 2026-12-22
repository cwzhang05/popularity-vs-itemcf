"""Figures of the KuaiRand results report, drawn from the result CSV files (nothing is recomputed here).

    python make_figures.py <result folder> <output folder> [en|zh]

fig_recall_by_h_<lang>.png     Recall@20 of ItemCF and the two popularity baselines by history length h (metrics.csv)
fig_recent_window_<lang>.png   Recall@20 of recent popularity by window length (recent_window.csv), with all-time
                               popularity and the best ItemCF value for comparison
fig_signals_<lang>.png         hit rate at h = 5 of the three methods with likes, long views and clicks as positives
                               (other_signals.csv)
fig_k27_<lang>.png             KuaiRand-27K: Recall@20 by h of ItemCF, all-time popularity and recent popularity with
                               windows of 7 and 1 days (k27/rec_kuairand27k*/metrics.csv)
Colours: Okabe-Ito (readable with colour-vision deficiency); every line also has its own marker and a direct label.
"""
import csv
import os
import sys

import matplotlib
import matplotlib.ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, GREEN, GREY = "#0072B2", "#E69F00", "#009E73", "#555555"

TEXT = {
    "en": {
        "h": "history length h (most recent liked videos used)",
        "recall": "Recall@20 (mean over 194 users)",
        "itemcf": "ItemCF",
        "pop_all": "All-time popularity",
        "pop_recent": "Recent popularity (7 days)",
        "window": "recent-popularity window (days before t*)",
        "recent": "Recent popularity",
        "best_icf": "ItemCF, best h (h = 5)",
        "hit": "hit rate (share of users with a hit in the top 20)",
        "signals": ["likes\n(194 users)", "long views\n(969 users)", "clicks\n(969 users)"],
        "pop_recent7": "Recent popularity (7 days)",
        "pop_recent1": "Recent popularity (1 day)",
        "recall27": "Recall@20 (mean over 12,118 users)",
    },
    "zh": {
        "h": "历史长度 h（使用最近点赞的视频数）",
        "recall": "Recall@20（194 个用户的平均值）",
        "itemcf": "ItemCF",
        "pop_all": "全时段热门",
        "pop_recent": "近期热门（7 天）",
        "window": "近期热门的时间窗口（t* 之前的天数）",
        "recent": "近期热门",
        "best_icf": "ItemCF 最佳 h（h = 5）",
        "hit": "命中率（前 20 中至少命中一个的用户比例）",
        "signals": ["点赞\n（194 个用户）", "完整观看\n（969 个用户）", "点击\n（969 个用户）"],
        "pop_recent7": "近期热门（7 天）",
        "pop_recent1": "近期热门（1 天）",
        "recall27": "Recall@20（12,118 个用户的平均值）",
    },
}


def read(path):
    with open(path, encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def style(ax):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.grid(axis="y", color="#dddddd", linewidth=0.8)
    ax.set_axisbelow(True)


def main():
    res, out, lang = sys.argv[1], sys.argv[2], (sys.argv[3] if len(sys.argv) > 3 else "en")
    t = TEXT[lang]
    if lang == "zh":
        plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
    plt.rcParams["axes.unicode_minus"] = False

    # Figure 1: Recall@20 by h
    m = read(os.path.join(res, "metrics.csv"))
    hs = sorted({int(r["h"]) for r in m})
    fig, ax = plt.subplots(figsize=(6.4, 3.4), dpi=200)
    lines = [("itemcf", BLUE, "o", "-"), ("pop_recent", ORANGE, "s", "--"), ("pop_all", GREEN, "^", ":")]
    for method, colour, marker, ls in lines:
        ys = [float(next(r for r in m if int(r["h"]) == h and r["method"] == method)["recall_at_20"]) for h in hs]
        ax.plot(hs, ys, color=colour, marker=marker, linestyle=ls, linewidth=2, markersize=6, label=t[method])
        ax.annotate(t[method], (hs[-1], ys[-1]), xytext=(6, 0), textcoords="offset points", va="center",
                    fontsize=8, color="#333333")
    ax.set_xticks(hs)
    ax.set_xlim(0.5, 14.5)
    ax.set_ylim(0, 0.0065)
    ax.set_xlabel(t["h"], fontsize=9)
    ax.set_ylabel(t["recall"], fontsize=9)
    ax.tick_params(labelsize=8)
    ax.legend(fontsize=8, frameon=False, loc="upper left", ncol=3)
    style(ax)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig_recall_by_h_%s.png" % lang))
    plt.close(fig)

    # Figure 2: recent-popularity window
    w = read(os.path.join(res, "recent_window.csv"))
    days = sorted({int(r["recent_window_days"]) for r in w})
    rec = [float(next(r for r in w if int(r["recent_window_days"]) == d)["pop_recent_recall_at_20"]) for d in days]
    pop_all = float(w[0]["pop_all_recall_at_20"])
    best_icf = max(float(r["itemcf_recall_at_20"]) for r in w)
    fig, ax = plt.subplots(figsize=(6.4, 3.2), dpi=200)
    ax.plot(days, rec, color=ORANGE, marker="s", linewidth=2, markersize=6, label=t["recent"])
    for d, y in zip(days, rec):
        above = y > pop_all                     # labels of low points go below, clear of the reference lines
        ax.annotate("%.4f" % y, (d, y), xytext=(0, 7 if above else -14), textcoords="offset points", ha="center",
                    fontsize=8, color="#333333")
    ax.axhline(pop_all, color=GREEN, linestyle=":", linewidth=2, label=t["pop_all"])
    ax.axhline(best_icf, color=BLUE, linestyle="-", linewidth=1.5, label=t["best_icf"])
    ax.set_xticks(days)
    ax.set_ylim(0, 0.022)
    ax.set_xlabel(t["window"], fontsize=9)
    ax.set_ylabel(t["recall"], fontsize=9)
    ax.tick_params(labelsize=8)
    ax.legend(fontsize=8, frameon=False, loc="upper right")
    style(ax)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig_recent_window_%s.png" % lang))
    plt.close(fig)
    # Figure 3: positive signal (h = 5)
    sig = read(os.path.join(res, "other_signals.csv"))
    names = ["kuairand", "kuairand_long_view", "kuairand_is_click"]
    fig, ax = plt.subplots(figsize=(6.4, 3.2), dpi=200)
    bars = [("itemcf", "hit_rate_itemcf", BLUE, None), ("pop_all", "hit_rate_pop_all", GREEN, "//"),
            ("pop_recent7", "hit_rate_pop_recent", ORANGE, "..")]
    width = 0.26
    for k, (label, col, colour, hatch) in enumerate(bars):
        ys = [float(next(r for r in sig if r["dataset"] == n and r["h"] == "5")[col]) for n in names]
        xs = [i + (k - 1) * (width + 0.02) for i in range(len(names))]
        ax.bar(xs, ys, width=width, color=colour, hatch=hatch, edgecolor="white", linewidth=0.5,
               label=t["itemcf"] if label == "itemcf" else t[label])
        for x, y in zip(xs, ys):
            ax.annotate("%.1f%%" % (100 * y), (x, y), xytext=(0, 2), textcoords="offset points", ha="center",
                        fontsize=7, color="#333333")
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels(t["signals"], fontsize=8)
    ax.yaxis.set_major_locator(matplotlib.ticker.MultipleLocator(0.05))
    ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    ax.set_ylabel(t["hit"], fontsize=8)
    ax.tick_params(labelsize=8)
    ax.legend(fontsize=8, frameon=False, loc="upper left")
    style(ax)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig_signals_%s.png" % lang))
    plt.close(fig)

    # Figure 5: KuaiRand-27K
    m7 = read(os.path.join(res, "k27", "rec_kuairand27k", "metrics.csv"))
    m1 = read(os.path.join(res, "k27", "rec_kuairand27k_recent1d", "metrics.csv"))
    hs = sorted({int(r["h"]) for r in m7})
    get = lambda m, h, meth: float(next(r for r in m if int(r["h"]) == h and r["method"] == meth)["recall_at_20"])
    fig, ax = plt.subplots(figsize=(6.4, 3.4), dpi=200)
    for key, m, meth, colour, marker, ls in [("pop_recent1", m1, "pop_recent", ORANGE, "D", "-"),
                                             ("pop_recent7", m7, "pop_recent", ORANGE, "s", "--"),
                                             ("pop_all", m7, "pop_all", GREEN, "^", ":"),
                                             ("itemcf", m7, "itemcf", BLUE, "o", "-")]:
        ys = [get(m, h, meth) for h in hs]
        ax.plot(hs, ys, color=colour, marker=marker, linestyle=ls, linewidth=2, markersize=6, label=t[key])
        ax.annotate(t[key], (hs[-1], ys[-1]), xytext=(6, 0), textcoords="offset points", va="center",
                    fontsize=8, color="#333333")
    ax.set_xticks(hs)
    ax.set_xlim(0.5, 15.5)
    ax.set_ylim(0, 0.0048)
    ax.set_xlabel(t["h"], fontsize=9)
    ax.set_ylabel(t["recall27"], fontsize=9)
    ax.tick_params(labelsize=8)
    ax.legend(fontsize=8, frameon=False, loc="upper left", ncol=2)
    style(ax)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig_k27_%s.png" % lang))
    plt.close(fig)
    print("figures written to", out)


if __name__ == "__main__":
    main()
