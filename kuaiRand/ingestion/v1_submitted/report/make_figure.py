"""Figure for the report: share of users with at least h liked events after cleaning.

Usage: python make_figure.py <results/entity_clean.txt> <output png>
It only plots the seven "user_history_length_at_least_h" lines that Job 3 (KuaiRandEntityProfile)
writes for the cleaned data; no statistic is recomputed here.
"""
import re
import sys

import matplotlib
matplotlib.use("Agg")  # render to a file, no window
import matplotlib.pyplot as plt

src, out = sys.argv[1], sys.argv[2]
TOTAL_USERS = 1000          # users in the raw logs; 29 of them have no like at all
EVALUATED = {1, 3, 5, 10}   # history lengths the project evaluates

# lines look like: user_history_length_at_least_10<TAB>748<TAB>77.03%
points = [(int(h), int(n)) for h, n in
          re.findall(r"^user_history_length_at_least_(\d+)\t(\d+)", open(src).read(), re.M)]
hs = [h for h, _ in points]
share = [n / TOTAL_USERS * 100 for _, n in points]

# colors: ink, muted text, blue for the evaluated thresholds, light blue for the others, surface
INK, MUTED, BLUE, LIGHT, SURF = "#0b0b0b", "#898781", "#2a78d6", "#a9c8ee", "#fcfcfb"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9})
fig, ax = plt.subplots(figsize=(6.2, 2.9), dpi=200)
fig.patch.set_facecolor(SURF)
ax.set_facecolor(SURF)
x = range(len(hs))  # one bar per threshold: Job 3 reports only these seven points
bars = ax.bar(x, share, width=0.62, color=[BLUE if h in EVALUATED else LIGHT for h in hs])
for b, v, (_, n) in zip(bars, share, points):  # value label above each bar
    ax.annotate(f"{v:.1f}%\n({n:,})", (b.get_x() + b.get_width() / 2, v), xytext=(0, 3),
                textcoords="offset points", ha="center", va="bottom", color=INK, fontsize=7.5)
ax.set_xticks(list(x), [f"h ≥ {h}" for h in hs])
ax.set_ylim(0, 115)
ax.set_yticks([0, 25, 50, 75, 100])
ax.set_ylabel("% of the 1,000 users", color=MUTED)
ax.set_xlabel("users with at least h distinct liked events (dark: evaluated in the project)", color=MUTED)
ax.grid(axis="y", color="#e8e7e3", lw=0.8)
ax.set_axisbelow(True)
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
for s in ("left", "bottom"):
    ax.spines[s].set_color("#d0cfca")
ax.tick_params(colors=MUTED)
fig.tight_layout()
fig.savefig(out, facecolor=SURF)
print("saved", out, list(zip(hs, share)))
