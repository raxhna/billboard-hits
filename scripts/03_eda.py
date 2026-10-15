"""
Week 2, part 2: exploratory charts for the report and the mid-semester slides.

Spark does all the heavy aggregation; only small summary tables are pulled
into pandas for plotting (the usual big-data pattern).

Reads   data/parquet/song_summary, data/parquet/top200_clean
Writes  docs/figures/fig1 ... fig6 (.png) and docs/eda_report.md

Run from the project folder:   python scripts\\03_eda.py
"""
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")                     # save files only, no pop-up windows
import matplotlib.pyplot as plt
import numpy as np
from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parents[1]
PQ = ROOT / "data" / "parquet"
DOCS = ROOT / "docs"
FIGS = DOCS / "figures"

FOCUS = ["Global", "United States"]
COLORS = {"Global": "#1DB954", "United States": "#191414"}
AUDIO = ["danceability", "energy", "loudness", "speechiness", "acousticness",
         "instrumentalness", "liveness", "valence", "tempo"]

plt.rcParams.update({"figure.dpi": 150, "axes.spines.top": False,
                     "axes.spines.right": False, "font.size": 10})


def save(fig, name):
    fig.tight_layout()
    fig.savefig(FIGS / name, bbox_inches="tight")
    plt.close(fig)
    print(f"  saved figures/{name}")


def main():
    spark = get_spark("BillboardHits-EDA")
    FIGS.mkdir(parents=True, exist_ok=True)
    rep = [f"# Week 2: EDA report\n\nGenerated {datetime.now():%Y-%m-%d %H:%M}.\n"]

    s = spark.read.parquet(str(PQ / "song_summary"))
    # True debuts only: drop songs already on the chart on day one of the data
    debuts = s.filter(F.col("region").isin(FOCUS) & ~F.col("left_censored")).cache()

    # ------------------------------------------- fig 1: how long do songs last?
    print("Fig 1: first-run length")
    buckets = (F.when(F.col("first_run_days") == 1, "1 day")
                .when(F.col("first_run_days") <= 7, "2-7 days")
                .when(F.col("first_run_days") <= 30, "8-30 days")
                .when(F.col("first_run_days") <= 90, "31-90 days")
                .otherwise("90+ days"))
    order = ["1 day", "2-7 days", "8-30 days", "31-90 days", "90+ days"]
    f1 = (debuts.withColumn("bucket", buckets).groupBy("region", "bucket").count()
                .toPandas().pivot(index="bucket", columns="region", values="count")
                .reindex(order).fillna(0))
    f1 = f1 / f1.sum()
    fig, ax = plt.subplots(figsize=(7, 3.8))
    x = np.arange(len(order))
    for i, reg in enumerate(FOCUS):
        if reg in f1:
            bars = ax.bar(x + (i - 0.5) * 0.38, f1[reg], 0.38, label=reg, color=COLORS[reg])
            ax.bar_label(bars, labels=[f"{v:.0%}" for v in f1[reg]], fontsize=8)
    ax.set_xticks(x, order)
    ax.set_ylabel("Share of debuting songs")
    ax.set_title("How long a song's first run in the Top 200 lasts")
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:.0%}"))
    ax.legend(frameon=False)
    save(fig, "fig1_first_run_length.png")
    rep += ["## Fig 1: first-run length\n", "![](figures/fig1_first_run_length.png)\n"]
    for reg in FOCUS:
        if reg in f1:
            rep.append(f"- {reg}: {f1.loc['1 day', reg]:.1%} of debuting songs leave after "
                       f"one day; {f1.loc['90+ days', reg]:.1%} last over 90 days.")
    rep.append("")

    # ---------------------------------- fig 2: survival by debut rank (preview)
    print("Fig 2: survival by debut rank")
    rank_b = (F.when(F.col("debut_rank") <= 10, "1-10")
               .when(F.col("debut_rank") <= 50, "11-50")
               .when(F.col("debut_rank") <= 100, "51-100")
               .when(F.col("debut_rank") <= 150, "101-150")
               .otherwise("151-200"))
    rorder = ["1-10", "11-50", "51-100", "101-150", "151-200"]
    f2 = (debuts.filter(F.col("on_chart_day7").isNotNull())
                .withColumn("rb", rank_b).groupBy("region", "rb")
                .agg(F.avg("on_chart_day7").alias("rate"), F.count("*").alias("n"))
                .toPandas())
    p2 = f2.pivot(index="rb", columns="region", values="rate").reindex(rorder)
    fig, ax = plt.subplots(figsize=(7, 3.8))
    for reg in FOCUS:
        if reg in p2:
            ax.plot(rorder, p2[reg], marker="o", lw=2, label=reg, color=COLORS[reg])
    ax.set_ylim(0, 1)
    ax.set_xlabel("Rank on debut day")
    ax.set_ylabel("Still in Top 200 seven days later")
    ax.set_title("Week-one survival by debut rank")
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:.0%}"))
    ax.legend(frameon=False)
    save(fig, "fig2_survival_by_debut_rank.png")
    rep += ["## Fig 2: week-one survival by debut rank (preliminary label)\n",
            "![](figures/fig2_survival_by_debut_rank.png)\n",
            "| Region | " + " | ".join(rorder) + " |", "|---" * (len(rorder) + 1) + "|"]
    for reg in FOCUS:
        if reg in p2:
            rep.append(f"| {reg} | " + " | ".join("n/a" if np.isnan(v) else f"{v:.0%}" for v in p2[reg]) + " |")
    rep.append("")

    # ------------------------------------- fig 3: audio coverage by debut year
    print("Fig 3: audio coverage")
    f3 = (debuts.groupBy("region", "debut_year")
                .agg(F.count("*").alias("n"),
                     F.sum((F.col("match_type") == "id").cast("int")).alias("id"),
                     F.sum((F.col("match_type") == "title_artist").cast("int")).alias("fb"))
                .orderBy("region", "debut_year").toPandas())
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.6), sharey=True)
    for ax, reg in zip(axes, FOCUS):
        d = f3[f3.region == reg]
        ax.bar(d.debut_year, d.id / d.n, color=COLORS[reg], label="Matched by Spotify ID")
        ax.bar(d.debut_year, d.fb / d.n, bottom=d.id / d.n, color=COLORS[reg], alpha=0.4,
               label="Matched by title + artist")
        ax.set_title(reg)
        ax.set_xlabel("Debut year")
        ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:.0%}"))
    axes[0].set_ylabel("Debuting songs with audio features")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=2, frameon=False,
               bbox_to_anchor=(0.5, -0.06))
    fig.suptitle("Audio-feature coverage by debut year")
    save(fig, "fig3_audio_coverage_by_year.png")
    rep += ["## Fig 3: audio-feature coverage by debut year\n",
            "![](figures/fig3_audio_coverage_by_year.png)\n",
            "| Region | Year | Songs | With audio |", "|---|---|---|---|"]
    for r in f3.itertuples():
        rep.append(f"| {r.region} | {r.debut_year} | {r.n:,} | {(r.id + r.fb) / r.n:.0%} |")
    rep.append("")

    # ---------------------- figs 4 + 5: audio features (matched, 2017-2020 only)
    print("Figs 4-5: audio features")
    model_cols = AUDIO + ["debut_rank", "days_on_chart", "on_chart_day7"]
    a = (debuts.filter(F.col("has_audio") & (F.col("debut_year") <= 2020))
               .select("region", *model_cols).toPandas())   # small: a few thousand rows
    a["log_days_on_chart"] = np.log1p(a["days_on_chart"])
    cols = AUDIO + ["debut_rank", "log_days_on_chart"]
    # Spearman (rank) correlation: robust to skew like tempo or instrumentalness
    corr = a[cols].corr(method="spearman")
    fig, ax = plt.subplots(figsize=(7.5, 6.2))
    im = ax.imshow(corr, cmap="RdBu_r", vmin=-1, vmax=1)
    ax.set_xticks(range(len(cols)), cols, rotation=45, ha="right")
    ax.set_yticks(range(len(cols)), cols)
    for i in range(len(cols)):
        for j in range(len(cols)):
            ax.text(j, i, f"{corr.iloc[i, j]:.2f}", ha="center", va="center", fontsize=7,
                    color="white" if abs(corr.iloc[i, j]) > 0.5 else "black")
    fig.colorbar(im, ax=ax, shrink=0.8, label="Spearman correlation")
    ax.set_title("Audio features vs. chart outcomes (Global + US debuts, 2017-2020)")
    save(fig, "fig4_correlations.png")

    # Standardized difference: survivors vs. drop-outs, in standard deviations
    b = a.dropna(subset=["on_chart_day7"])
    z = (b[AUDIO] - b[AUDIO].mean()) / b[AUDIO].std()
    diff = (z[b.on_chart_day7 == 1].mean() - z[b.on_chart_day7 == 0].mean()).sort_values()
    fig, ax = plt.subplots(figsize=(7, 3.8))
    ax.barh(diff.index, diff.values, color=["#191414" if v < 0 else "#1DB954" for v in diff])
    ax.axvline(0, color="grey", lw=0.8)
    ax.set_xlabel("Survivors minus drop-outs (standard deviations)")
    ax.set_title("Audio profile of songs still charting after a week")
    save(fig, "fig5_audio_survivors_vs_dropouts.png")

    strongest = corr["log_days_on_chart"].drop(["log_days_on_chart"]).abs().sort_values(ascending=False)
    rep += ["## Fig 4: correlations\n", "![](figures/fig4_correlations.png)\n",
            f"Based on {len(a):,} matched Global + US debuts from 2017-2020.\n",
            "Strongest links to (log) days on chart:"]
    rep += [f"- {c}: {corr.loc[c, 'log_days_on_chart']:+.2f}" for c in strongest.index[:5]]
    rep += ["", "## Fig 5: survivors vs. drop-outs\n",
            "![](figures/fig5_audio_survivors_vs_dropouts.png)\n",
            f"Songs compared: {len(b):,} ({b.on_chart_day7.mean():.1%} survived week one). "
            "Gaps under about 0.1 standard deviations are small.\n"]

    # -------------------------------- fig 6: daily debuts, with album-drop spikes
    print("Fig 6: daily debuts")
    g = s.filter((F.col("region") == "Global") & ~F.col("left_censored"))
    daily = g.groupBy("debut_date").count().orderBy("debut_date").toPandas()
    # The artist with the most debuts on each of the 5 busiest days
    top_days = daily.nlargest(5, "count")
    top_art = (g.filter(F.col("debut_date").isin(list(top_days.debut_date)))
                .withColumn("lead", F.split("artist", ", ").getItem(0))
                .groupBy("debut_date", "lead").count()
                .orderBy("debut_date", F.desc("count")).toPandas()
                .drop_duplicates("debut_date"))
    fig, ax = plt.subplots(figsize=(9, 3.6))
    ax.plot(daily.debut_date, daily["count"], lw=0.7, color="#1DB954")
    # Number the spikes and list them in a box, so nearby labels can't collide
    top_art = top_art.sort_values("debut_date").reset_index(drop=True)
    lines = []
    for k, r in enumerate(top_art.itertuples(), start=1):
        y = daily.loc[daily.debut_date == r.debut_date, "count"].iloc[0]
        ax.plot(r.debut_date, y, "o", color="#191414", ms=4)
        ax.annotate(str(k), (r.debut_date, y), textcoords="offset points",
                    xytext=(0, 5), ha="center", fontsize=8, weight="bold")
        lines.append(f"{k}. {r.debut_date:%b %d, %Y}: {r.lead}")
    ax.text(1.01, 1, "\n".join(lines), transform=ax.transAxes, va="top", fontsize=8)
    ax.set_ylim(0, daily["count"].max() * 1.15)
    ax.set_ylabel("New songs entering")
    ax.set_title("Global Top 200: new entries per day (spikes = album releases)")
    save(fig, "fig6_daily_debuts_global.png")
    rep += ["## Fig 6: daily debuts (Global)\n", "![](figures/fig6_daily_debuts_global.png)\n",
            f"Median new entries per day: {daily['count'].median():.0f}. Busiest days:"]
    rep += [f"- {r.debut_date}: {int(daily.loc[daily.debut_date == r.debut_date, 'count'].iloc[0])} "
            f"debuts, led by {r.lead} ({r.count})" for r in top_art.itertuples()]
    rep.append("")

    # ------------------------------------------------------- outlier tables
    print("Outlier tables")
    def table(df, title):
        rows = df.select("title", "artist", "debut_date", "debut_rank", "peak_rank",
                         "days_on_chart").collect()
        out = [f"### {title}\n", "| Title | Artist | Debut | Debut rank | Peak | Days |",
               "|---|---|---|---|---|---|"]
        out += [f"| {r.title} | {r.artist} | {r.debut_date} | {r.debut_rank} | "
                f"{r.peak_rank} | {r.days_on_chart} |" for r in rows]
        return out + [""]

    gl = s.filter(F.col("region") == "Global")
    rep += ["## Outliers (Global)\n"]
    rep += table(gl.orderBy(F.desc("days_on_chart")).limit(10), "Longest-charting songs")
    rep += table(gl.filter(~F.col("left_censored") & (F.col("debut_rank") > 150))
                   .orderBy(F.desc("days_on_chart")).limit(10),
                 "Slow burners: debuted below #150 but lasted longest")
    rep += table(gl.filter(~F.col("left_censored") & (F.col("debut_rank") <= 20)
                           & (F.col("first_run_days") == 1))
                   .orderBy("debut_rank").limit(10),
                 "One-day wonders: debuted in the top 20, gone the next day")

    # --------------------------------------------- what this means for modeling
    bal = debuts.filter(F.col("on_chart_day7").isNotNull()).agg(
        F.avg("on_chart_day7")).first()[0]
    rep += ["## What this means for modeling (draft notes)\n",
            f"- Class balance: {bal:.1%} of Global + US debuts survive week one, so the "
            "classes are imbalanced. Report precision, recall and AUC, not just accuracy.",
            "- Debut rank separates survivors sharply (Fig 2), so early-chart features "
            "should be strong. Compare a chart-only model with chart + audio.",
            "- Audio gaps between survivors and drop-outs are modest (Fig 5): expect "
            "audio features to add a little, not a lot.",
            "- Limit the model to 2017-2020 debuts because audio coverage collapses in "
            "2021 (Fig 3).",
            "- Release-day spikes (Fig 6) mean many debuts arrive together; album-release "
            "context could be a useful week 3 feature (e.g. number of same-artist debuts that day).",
            ""]

    (DOCS / "eda_report.md").write_text("\n".join(rep), encoding="utf-8")
    print(f"\nSaved {DOCS / 'eda_report.md'}")
    spark.stop()


if __name__ == "__main__":
    main()
