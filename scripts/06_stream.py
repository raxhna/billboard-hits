"""
Week 5: real-time streaming simulation with Spark Structured Streaming.

A "producer" thread replays the 2020 Global + US Top 200 charts one day at a
time, dropping each day as a new file into a landing folder, the way a daily
feed would arrive. A Structured Streaming query picks up one file per
micro-batch and, for every batch:

  1. merges each song's Spotify IDs (same song key as the batch pipeline)
  2. spots new entries (songs never seen before in that market)
  3. scores each new entry with the trained GBT model (models/gbt_chart),
     using a stream-static join to the debut-day feature table
  4. keeps a 7-day rolling average rank per song and finds the biggest climbers
  5. counts songs that dropped off since the previous day

When the replay ends, the live predictions are checked against what actually
happened 7 chart days later.

Reads   data/parquet/top200_clean, data/parquet/features, models/gbt_chart
Writes  data/stream/...                    landing files, checkpoint, logs
        docs/stream_report.md, docs/figures/fig10_stream_replay.png

Run from the project folder:   python scripts\\06_stream.py
Options:  --days 90     how many 2020 chart days to replay (default 90)
          --delay 0.5   seconds between days arriving (default 0.5)
"""
import argparse
import shutil
import threading
import time
from collections import defaultdict, deque
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from spark_session import get_spark
from text_utils import BLACK, DOCS, FIGS, FOCUS, GREEN, MODELS, PQ, ROOT, song_key

STREAM = ROOT / "data" / "stream"
LANDING, CHECKPOINT = STREAM / "landing", STREAM / "checkpoint"
WINDOW = 7          # rolling-rank window, in chart days
OFF_CHART = 201     # rank used for a day the song was not on the chart


def auc_score(y, p):
    """Area under the ROC curve via the rank-sum formula (no extra libraries)."""
    y, p = np.asarray(y), np.asarray(p)
    pos, neg = y.sum(), len(y) - y.sum()
    if pos == 0 or neg == 0:
        return float("nan")
    ranks = pd.Series(p).rank().values
    return float((ranks[y == 1].sum() - pos * (pos + 1) / 2) / (pos * neg))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--delay", type=float, default=0.5)
    args = ap.parse_args()

    spark = get_spark("BillboardHits-Stream")
    FIGS.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(STREAM, ignore_errors=True)
    LANDING.mkdir(parents=True)

    # ----------------------------------------------------- static inputs
    clean = (spark.read.parquet(str(PQ / "top200_clean"))
             .filter(F.col("region").isin(FOCUS)))
    cols = [F.col("region"), F.col("date"), F.col("rank").cast("int").alias("rank"),
            F.col("track_id"), F.col("title"), F.col("artist"),
            F.col("streams").cast("double").alias("streams")]
    replay = clean.filter(F.year("date") == 2020).select(*cols)
    dates = sorted(r["date"] for r in replay.select("date").distinct().collect())[:args.days]
    replay_pd = replay.filter(F.col("date").isin(dates)).toPandas()
    schema = replay.schema

    # Songs each market had already seen before the replay starts
    seen = defaultdict(set)
    for r in (clean.filter(F.col("date") < dates[0])
              .select("region", song_key("title", "artist").alias("k")).distinct().collect()):
        seen[r["region"]].add(r["k"])

    # Feature table acts as a small feature store for the stream-static join
    store = (spark.read.parquet(str(PQ / "features"))
             .filter(F.col("region").isin(FOCUS) & (F.col("debut_year") == 2020))
             .fillna(0, subset=["log_streams", "streams_vs_cutoff"])
             .withColumnRenamed("debut_date", "date").cache())
    store.count()
    model = PipelineModel.load(str(MODELS / "gbt_chart"))

    # ----------------------------------------------------- micro-batch logic
    history = defaultdict(lambda: deque(maxlen=WINDOW))   # (region, song) -> ranks
    on_chart_yesterday = defaultdict(set)
    batch_log, predictions = [], []

    def process(batch_df, batch_id):
        t = time.time()
        songs = (batch_df.withColumn("song_key", song_key("title", "artist"))
                 .groupBy("region", "date", "song_key")
                 .agg(F.min("rank").alias("rank"), F.max("title").alias("title"),
                      F.max("artist").alias("artist")))
        today = songs.toPandas()
        if today.empty:
            return

        # Score new debuts: stream-static join to the feature store, then the model
        scored = (model.transform(songs.select("region", "date", "song_key")
                                  .join(store, ["region", "date", "song_key"]))
                  .select("region", "date", "song_key", "title", "debut_rank",
                          vector_to_array("probability")[1].alias("p_survive"),
                          "prediction", "survived_7d")
                  .toPandas())
        predictions.append(scored)

        for region, g in today.groupby("region"):
            day = g["date"].iloc[0]
            keys = set(g["song_key"])
            new = keys - seen[region]
            seen[region] |= keys
            exits = on_chart_yesterday[region] - keys
            on_chart_yesterday[region] = keys

            # 7-day rolling average rank (days off the chart count as 201)
            ranks = dict(zip(g["song_key"], g["rank"]))
            for k in set(ranks) | {k for (r, k) in history if r == region}:
                history[(region, k)].append(ranks.get(k, OFF_CHART))
            g = g.assign(rolling=[np.mean(history[(region, k)]) for k in g["song_key"]],
                         n_hist=[len(history[(region, k)]) for k in g["song_key"]])
            g["momentum"] = g["rolling"] - g["rank"]          # > 0 means climbing
            climber = g[g.n_hist >= 3].sort_values("momentum", ascending=False).head(1)
            s = scored[scored.region == region]
            batch_log.append({
                "batch": batch_id, "date": day, "region": region, "songs": len(keys),
                "new_entries": len(new), "scored_debuts": len(s),
                "predicted_survivors": int(s["prediction"].sum()) if len(s) else 0,
                "exits": len(exits) if batch_id > 0 else 0,
                "top_climber": (f"{climber['title'].iloc[0]} (#{int(climber['rank'].iloc[0])}, "
                                f"7-day avg {climber['rolling'].iloc[0]:.0f})" if len(climber) else ""),
                "seconds": round(time.time() - t, 2)})
        last = batch_log[-1]
        print(f"  batch {batch_id:3d}  {last['date']}  new entries: "
              f"{sum(b['new_entries'] for b in batch_log if b['batch'] == batch_id):3d}  "
              f"({time.time() - t:.1f}s)")

    # ----------------------------------------------------- producer + stream
    def producer():
        for d in dates:
            day = replay_pd[replay_pd["date"] == d]
            tmp = LANDING / f".tmp_{d}.parquet"       # hidden name: Spark ignores it
            day.to_parquet(tmp, index=False)
            tmp.rename(LANDING / f"chart_{d}.parquet")  # appears all at once
            time.sleep(args.delay)

    stream = (spark.readStream.schema(schema)
              .option("maxFilesPerTrigger", 1)          # one chart day per micro-batch
              .parquet(str(LANDING)))
    t0 = time.time()
    query = (stream.writeStream.foreachBatch(process)
             .option("checkpointLocation", str(CHECKPOINT)).start())
    print(f"Streaming {len(dates)} chart days ({dates[0]} to {dates[-1]}) for {', '.join(FOCUS)}...")
    feed = threading.Thread(target=producer)
    feed.start()
    feed.join()
    query.processAllAvailable()
    query.stop()
    elapsed = time.time() - t0

    # ----------------------------------------------------- evaluate + report
    log = pd.DataFrame(batch_log).sort_values(["date", "region"])
    log.to_csv(STREAM / "batch_log.csv", index=False)
    preds = pd.concat(predictions, ignore_index=True) if predictions else pd.DataFrame()
    preds.to_csv(STREAM / "live_predictions.csv", index=False)
    known = preds.dropna(subset=["survived_7d"])
    y, yhat = known["survived_7d"].astype(int).values, known["prediction"].astype(int).values
    tp, fp = int(((yhat == 1) & (y == 1)).sum()), int(((yhat == 1) & (y == 0)).sum())
    fn = int(((yhat == 0) & (y == 1)).sum())
    live = {"scored": len(preds), "auc": auc_score(y, known["p_survive"]),
            "accuracy": float((y == yhat).mean()) if len(y) else float("nan"),
            "precision": tp / (tp + fp) if tp + fp else float("nan"),
            "recall": tp / (tp + fn) if tp + fn else float("nan")}

    fig, axes = plt.subplots(2, 1, figsize=(9, 5), sharex=True)
    for ax, reg in zip(axes, FOCUS):
        d = log[log.region == reg]
        ax.bar(pd.to_datetime(d["date"]), d["new_entries"], color=GREEN, label="New entries")
        ax.plot(pd.to_datetime(d["date"]), d["predicted_survivors"], color=BLACK, marker="o",
                ms=3, lw=1.2, label="Predicted to survive a week")
        ax.set_title(reg, fontsize=10, loc="left")
        ax.set_ylabel("Songs")
    axes[0].legend(frameon=False, fontsize=8, loc="upper right")
    fig.suptitle("Streaming replay of 2020 daily charts: new entries scored as they arrive")
    fig.tight_layout(); fig.savefig(FIGS / "fig10_stream_replay.png", bbox_inches="tight"); plt.close(fig)

    busiest = log.sort_values("new_entries", ascending=False).head(3)
    rep = [f"# Week 5: streaming simulation\n\nGenerated {datetime.now():%Y-%m-%d %H:%M}.\n",
           f"- Replayed {len(dates)} chart days ({dates[0]} to {dates[-1]}) for {', '.join(FOCUS)}: "
           f"{len(replay_pd):,} chart rows, one day per micro-batch",
           f"- Total time {elapsed:.0f}s; median batch {log['seconds'].median():.1f}s "
           f"(the {args.delay}s gap between files is the simulated arrival time)",
           f"- New entries detected: {int(log['new_entries'].sum()):,}; "
           f"debuts scored by the model: {live['scored']:,}",
           f"- Live accuracy once the outcome was known: {live['accuracy']:.1%}, AUC {live['auc']:.3f}, "
           f"precision {live['precision']:.1%}, recall {live['recall']:.1%}",
           "", "Busiest days:"]
    rep += [f"- {r.date} {r.region}: {r.new_entries} new entries, "
            f"{r.predicted_survivors} predicted to survive" for r in busiest.itertuples()]
    rep += ["", "Sample of the batch log (Global):", "",
            "| Date | Songs | New | Predicted survivors | Dropped off | Biggest climber |",
            "|---|---|---|---|---|---|"]
    rep += [f"| {r.date} | {r.songs} | {r.new_entries} | {r.predicted_survivors} | {r.exits} | "
            f"{r.top_climber} |" for r in log[log.region == "Global"].head(10).itertuples()]
    (DOCS / "stream_report.md").write_text("\n".join(rep), encoding="utf-8")
    print("\n".join(rep))
    spark.stop()


if __name__ == "__main__":
    main()
