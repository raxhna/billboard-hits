"""
Week 6: dashboard + one results file for the final report and slides.

Builds
    docs/figures/fig11_market_volatility.png   Global vs US vs every other market
    docs/dashboard.html     open in any browser (self-contained, figures embedded)
    docs/final_results.md   every report stitched together: send this one for the write-up

Reads   data/parquet/top200_clean, features, region_stats, test_predictions
        docs/*_report.md, docs/model_metrics.json, data/stream/live_predictions.csv

Run from the project folder:   python scripts\\07_dashboard.py
"""
import base64
import json
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import functions as F

from spark_session import get_spark
from text_utils import BLACK, DOCS, FIGS, FOCUS, GREEN, GREY, PQ, ROOT

plt.rcParams.update({"figure.dpi": 150, "axes.spines.top": False,
                     "axes.spines.right": False, "font.size": 10})


def img(name):
    p = FIGS / name
    if not p.exists():
        return ""
    data = base64.b64encode(p.read_bytes()).decode()
    return f'<img src="data:image/png;base64,{data}" alt="{name}">'


def main():
    spark = get_spark("BillboardHits-Dashboard")

    # ------------------------------------------------- market volatility figure
    rs = spark.read.parquet(str(PQ / "region_stats")).toPandas()
    rs = rs[rs.debuts >= 100]                       # skip tiny markets
    fig, ax = plt.subplots(figsize=(7, 4.4))
    others = rs[~rs.region.isin(FOCUS)]
    ax.scatter(others.debuts_per_day, others.week_survival, s=18, color=GREY, label="Other markets")
    for reg, col in zip(FOCUS, [GREEN, BLACK]):
        r = rs[rs.region == reg]
        ax.scatter(r.debuts_per_day, r.week_survival, s=70, color=col, label=reg, zorder=3)
    for r in pd.concat([rs.nlargest(2, "debuts_per_day"), rs.nsmallest(2, "debuts_per_day")]).itertuples():
        if r.region not in FOCUS:
            ax.annotate(r.region, (r.debuts_per_day, r.week_survival), fontsize=7,
                        xytext=(4, 2), textcoords="offset points")
    ax.set_xlabel("New songs entering the Top 200 per chart day (volatility)")
    ax.set_ylabel("Debuts still charting 7 days later")
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:.0%}"))
    ax.set_title("Market volatility: churn vs. week-one survival")
    ax.legend(frameon=False, fontsize=8)
    fig.tight_layout(); fig.savefig(FIGS / "fig11_market_volatility.png", bbox_inches="tight"); plt.close(fig)

    # ------------------------------------------------------------ KPI numbers
    clean = spark.read.parquet(str(PQ / "top200_clean"))
    feats = spark.read.parquet(str(PQ / "features"))
    k = clean.agg(F.count("*").alias("rows"), F.countDistinct("region").alias("regions"),
                  F.countDistinct("track_id").alias("ids")).first()
    n_songs = feats.select("song_key").distinct().count()
    m = json.loads((DOCS / "model_metrics.json").read_text(encoding="utf-8"))
    best = m["models"]["Gradient-boosted trees (tuned)"]
    base = m["models"]["Baseline (debut rank only)"]
    live_path = ROOT / "data" / "stream" / "live_predictions.csv"
    live_acc = ""
    if live_path.exists():
        lp = pd.read_csv(live_path).dropna(subset=["survived_7d"])
        if len(lp):
            live_acc = f"{(lp.survived_7d == lp.prediction).mean():.0%}"

    preds = spark.read.parquet(str(PQ / "test_predictions"))
    top_calls = (preds.filter(F.col("region") == "Global").orderBy(F.desc("p_survive"))
                 .limit(8).toPandas())
    misses = (preds.filter((F.col("region") == "Global") & (F.col("survived_7d") == 1))
              .orderBy("p_survive").limit(5).toPandas())

    def rows(df, cols):
        return "".join("<tr>" + "".join(f"<td>{r[c]}</td>" for c in cols) + "</tr>"
                       for _, r in df.iterrows())

    for d in (top_calls, misses):
        d["p_survive"] = d["p_survive"].map(lambda v: f"{v:.0%}")
        d["survived_7d"] = d["survived_7d"].map(lambda v: "yes" if v == 1 else "no")

    model_rows = "".join(
        f"<tr><td>{n}</td><td>{v['auc_roc']:.3f}</td><td>{v['accuracy']:.1%}</td>"
        f"<td>{v['precision']:.1%}</td><td>{v['recall']:.1%}</td><td>{v['f1']:.3f}</td></tr>"
        for n, v in m["models"].items())

    kpis = [(f"{k['rows'] / 1e6:.1f}M", "clean Top 200 chart rows"),
            (f"{n_songs:,}", f"songs ({k['ids']:,} Spotify IDs merged)"),
            (str(k["regions"]), "markets"),
            (f"{best['auc_roc']:.2f}", f"test AUC (baseline {base['auc_roc']:.2f})"),
            (live_acc or "n/a", "live accuracy in the stream")]
    kpi_html = "".join(f'<div class="kpi"><b>{v}</b><span>{t}</span></div>' for v, t in kpis)

    sections = [
        ("How long songs last", ["fig1_first_run_length.png", "fig2_survival_by_debut_rank.png"]),
        ("Model results", ["fig7_model_comparison.png", "fig8_roc_curves.png"]),
        ("What drives survival", ["fig9_feature_importance.png", "fig4_correlations.png"]),
        ("Markets and streaming", ["fig11_market_volatility.png", "fig10_stream_replay.png"]),
        ("Data coverage and release days", ["fig3_audio_coverage_by_year.png",
                                            "fig6_daily_debuts_global.png"]),
    ]
    body = "".join(f"<h2>{t}</h2><div class='grid'>{''.join(img(f) for f in figs)}</div>"
                   for t, figs in sections)

    html = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Billboard Hits dashboard</title>
<style>
body{{margin:0;background:#000;color:#fff;font-family:Lato,Segoe UI,Arial,sans-serif}}
main{{max-width:1200px;margin:auto;padding:32px 24px 64px}}
h1{{color:{GREEN};font-size:44px;margin:0}} h2{{color:{GREEN};margin:40px 0 12px}}
p.sub{{color:#B3B3B3;margin:6px 0 24px}}
.kpis{{display:flex;flex-wrap:wrap;gap:16px}}
.kpi{{flex:1;min-width:170px;border:1.5px solid {GREEN};border-radius:10px;padding:14px 16px}}
.kpi b{{display:block;font-size:32px;color:{GREEN}}} .kpi span{{color:#B3B3B3;font-size:14px}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(420px,1fr));gap:16px}}
.grid img{{width:100%;background:#fff;border-radius:8px}}
table{{border-collapse:collapse;width:100%;font-size:14px}}
td,th{{border-bottom:1px solid #2A2A2A;padding:6px 8px;text-align:left}} th{{color:{GREEN}}}
</style></head><body><main>
<h1>Billboard Hits</h1>
<p class="sub">Predicting whether a song stays in Spotify's Top 200 one week after it debuts.
Spotify Charts 2017-2021 + audio features. Built {datetime.now():%b %d, %Y}.</p>
<div class="kpis">{kpi_html}</div>
<h2>Model comparison (test: 2020 debuts)</h2>
<table><tr><th>Model</th><th>AUC</th><th>Accuracy</th><th>Precision</th><th>Recall</th><th>F1</th></tr>
{model_rows}</table>
{body}
<h2>Most confident survival calls (Global, 2020)</h2>
<table><tr><th>Title</th><th>Artist</th><th>Debut</th><th>Debut rank</th><th>P(survive)</th><th>Survived?</th></tr>
{rows(top_calls, ["title", "artist", "debut_date", "debut_rank", "p_survive", "survived_7d"])}</table>
<h2>Surprise survivors the model missed (Global, 2020)</h2>
<table><tr><th>Title</th><th>Artist</th><th>Debut</th><th>Debut rank</th><th>P(survive)</th><th>Survived?</th></tr>
{rows(misses, ["title", "artist", "debut_date", "debut_rank", "p_survive", "survived_7d"])}</table>
</main></body></html>"""
    (DOCS / "dashboard.html").write_text(html, encoding="utf-8")

    # ------------------------------------------ one file with every result
    parts = [f"# Billboard Hits: all results\n\nGenerated {datetime.now():%Y-%m-%d %H:%M}.\n",
             "## Market table\n", rs.sort_values("debuts_per_day").to_string(index=False), "",
             "## Confident calls (Global)\n", top_calls.to_string(index=False), "",
             "## Missed survivors (Global)\n", misses.to_string(index=False), ""]
    for name in ["join_report.md", "eda_report.md", "features_report.md",
                 "model_report.md", "stream_report.md"]:
        p = DOCS / name
        parts += [f"\n---\n<!-- {name} -->\n", p.read_text(encoding="utf-8") if p.exists()
                  else f"({name} not found - run its script)"]
    parts += ["\n---\n## model_metrics.json\n```json",
              (DOCS / "model_metrics.json").read_text(encoding="utf-8"), "```"]
    (DOCS / "final_results.md").write_text("\n".join(parts), encoding="utf-8")
    print(f"Saved {DOCS / 'dashboard.html'}\nSaved {DOCS / 'final_results.md'}")
    spark.stop()


if __name__ == "__main__":
    main()
