"""
Week 3: one history per song, the survival label, and debut-day features.

Fixes the "same song, many Spotify IDs" problem from the mid-semester slides:
every ID of a song (single, album version, re-release) is merged under one key
(cleaned title + lead artist) before anything is counted.

Label  (what the model predicts)
    survived_7d = 1 if the song is still in that region's Top 200 exactly
    7 chart days after its debut, else 0.

Features  (only things known ON the debut day, so nothing leaks from the future)
    debut_rank, log_streams, streams_vs_cutoff, debut weekday, same-artist debuts
    that day (album drops), collaboration flag, the artist's earlier chart record
    in that region (window functions), and the audio features when matched.

Reads   data/parquet/top200_clean, data/parquet/track_matches
Writes  data/parquet/features        one row per region + song
        data/parquet/region_stats    one row per region (market comparison)
        docs/features_report.md

Run from the project folder:   python scripts\\04_features.py
"""
import time
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_session import get_spark
from text_utils import AUDIO_COLS, DOCS, FOCUS, PQ, lead_artist_key, pct, song_key

LABEL_DAY = 7


def main():
    t0 = time.time()
    spark = get_spark("BillboardHits-Features")
    rep = [f"# Week 3: song merge, label and features\n\nGenerated {datetime.now():%Y-%m-%d %H:%M}.\n"]

    clean = (spark.read.parquet(str(PQ / "top200_clean"))
             .withColumn("song_key", song_key("title", "artist"))
             .withColumn("lead_key", lead_artist_key("artist")))

    # ------------------------------------------------ 1. merge each song's IDs
    ids_per_song = clean.groupBy("song_key").agg(F.countDistinct("track_id").alias("n_ids"))
    id_stats = ids_per_song.agg(F.count("*").alias("songs"),
                                F.sum((F.col("n_ids") > 1).cast("int")).alias("multi"),
                                F.max("n_ids").alias("max_ids")).first()
    worst = (ids_per_song.orderBy(F.desc("n_ids")).limit(5)
             .join(clean.select("song_key", "title", "artist").dropDuplicates(["song_key"]), "song_key")
             .orderBy(F.desc("n_ids")).collect())

    # Song-day table: one row per region + song + chart day (best rank across its IDs)
    song_day = (clean.groupBy("region", "song_key", "day_idx").agg(
        F.min("rank").alias("rank"),
        F.max("streams").alias("streams"),
        F.first("date").alias("date"),
        F.max("title").alias("title"),
        F.max("artist").alias("artist"),
        F.max("lead_key").alias("lead_key")))

    region_days = clean.groupBy("region").agg(F.max("day_idx").alias("region_days"))
    # Streams needed to make the chart that day (the #200 song's streams)
    day_ctx = clean.groupBy("region", "day_idx").agg(F.min("streams").alias("cutoff_streams"))

    # ------------------------------------------- 2. debut + label per song
    w_song = Window.partitionBy("region", "song_key")
    songs = (song_day
             .withColumn("debut_idx", F.min("day_idx").over(w_song))
             .withColumn("rel_day", F.col("day_idx") - F.col("debut_idx"))
             .groupBy("region", "song_key").agg(
                 F.max("title").alias("title"),
                 F.max("artist").alias("artist"),
                 F.max("lead_key").alias("lead_key"),
                 F.min("debut_idx").alias("debut_idx"),
                 F.min("date").alias("debut_date"),
                 F.min_by("rank", "day_idx").alias("debut_rank"),
                 F.min_by("streams", "day_idx").alias("debut_streams"),
                 F.min("rank").alias("peak_rank"),            # outcome, NOT a feature
                 F.count("*").alias("days_on_chart"),         # outcome, NOT a feature
                 F.max((F.col("rel_day") == 1).cast("int")).alias("on_day1"),
                 F.max((F.col("rel_day") == LABEL_DAY).cast("int")).alias("on_day7")))

    songs = (songs.join(F.broadcast(region_days), "region")
             .join(day_ctx.withColumnRenamed("day_idx", "debut_idx"), ["region", "debut_idx"], "left")
             .withColumn("left_censored", F.col("debut_idx") == 1)
             .withColumn("right_censored", F.col("debut_idx") + LABEL_DAY > F.col("region_days"))
             .withColumn("survived_7d", F.when(F.col("right_censored"), None)
                                         .otherwise(F.col("on_day7")).cast("double")))

    # ----------------------------------------------- 3. debut-day features
    w_day = Window.partitionBy("region", "debut_idx")
    w_artist_day = Window.partitionBy("region", "lead_key", "debut_idx")
    w_artist = Window.partitionBy("region", "lead_key").orderBy("debut_idx")
    # Labels of earlier songs are only known 7 chart days after their debut,
    # so the "track record" window stops 7 days back. No peeking ahead.
    known_before = w_artist.rangeBetween(Window.unboundedPreceding, -LABEL_DAY)
    any_before = w_artist.rangeBetween(Window.unboundedPreceding, -1)

    songs = (songs
             .withColumn("log_streams", F.log1p(F.col("debut_streams")))
             .withColumn("streams_vs_cutoff",
                         F.col("debut_streams") / F.greatest(F.col("cutoff_streams"), F.lit(1)))
             .withColumn("debut_dow", F.dayofweek("debut_date"))        # 1 = Sunday
             .withColumn("is_friday", (F.col("debut_dow") == 6).cast("int"))
             .withColumn("debut_year", F.year("debut_date"))
             .withColumn("debuts_that_day", F.count("*").over(w_day))
             .withColumn("same_artist_debuts", F.count("*").over(w_artist_day))
             .withColumn("is_collab", (F.col("artist").contains(", ")
                                       | F.lower("title").rlike(r"\b(feat|ft|with)\b")).cast("int"))
             .withColumn("artist_prior_songs", F.count("*").over(any_before))
             .withColumn("artist_prior_surv", F.avg("survived_7d").over(known_before))
             .withColumn("artist_prior_best_debut", F.min("debut_rank").over(any_before))
             .fillna({"artist_prior_surv": -1.0, "artist_prior_best_debut": 201}))

    # ----------------------------------------------- 4. audio features per song
    # A song can have several IDs; use whichever matched (exact ID match first).
    matches = spark.read.parquet(str(PQ / "track_matches"))
    w_pick = Window.partitionBy("song_key").orderBy(
        F.when(F.col("match_type") == "id", 0).otherwise(1), F.desc("popularity"))
    audio = (clean.select("song_key", "track_id").distinct()
             .join(matches, "track_id")
             .withColumn("_rn", F.row_number().over(w_pick)).filter("_rn = 1")
             .select("song_key", *AUDIO_COLS, "mode", "explicit",
                     (F.col("duration_ms") / 60000).alias("duration_min"),
                     "match_type"))
    feats = (songs.join(audio, "song_key", "left")
             .withColumn("has_audio", F.col("match_type").isNotNull()))

    feats.repartition(8).write.mode("overwrite").parquet(str(PQ / "features"))
    feats = spark.read.parquet(str(PQ / "features")).cache()

    # ----------------------------------------------- 5. market comparison table
    debuts = feats.filter(~F.col("left_censored"))
    region_stats = (debuts.groupBy("region").agg(
        F.count("*").alias("debuts"),
        F.first("region_days").alias("chart_days"),
        F.avg(1 - F.col("on_day1")).alias("gone_next_day"),
        F.avg("survived_7d").alias("week_survival"),
        F.expr("percentile_approx(days_on_chart, 0.5)").alias("median_days"))
        .withColumn("debuts_per_day", F.col("debuts") / F.col("chart_days")))
    region_stats.coalesce(1).write.mode("overwrite").parquet(str(PQ / "region_stats"))
    rs = region_stats.toPandas().sort_values("debuts_per_day")

    # ---------------------------------------------------------------- report
    n_id_debuts = (clean.groupBy("region", "track_id").agg(F.min("day_idx").alias("d"))
                   .filter("d > 1").count())
    n_song_debuts = debuts.count()
    model_rows = debuts.filter(F.col("survived_7d").isNotNull()
                               & F.col("debut_year").between(2017, 2020))
    bal = model_rows.groupBy("debut_year").agg(
        F.count("*").alias("n"), F.avg("survived_7d").alias("rate"),
        F.avg(F.col("has_audio").cast("int")).alias("audio")).orderBy("debut_year").collect()
    focus = (debuts.filter(F.col("region").isin(FOCUS)).groupBy("region")
             .agg(F.count("*").alias("n"), F.avg(1 - F.col("on_day1")).alias("one_day"),
                  F.avg("survived_7d").alias("surv")).orderBy("region").collect())

    rep += [
        "## 1. Merging Spotify IDs into songs\n",
        f"- Distinct songs (title + lead artist): {id_stats['songs']:,}",
        f"- Songs with more than one Spotify ID: {id_stats['multi']:,} "
        f"({pct(id_stats['multi'], id_stats['songs'])}); most IDs for one song: {id_stats['max_ids']}",
        f"- Debuts counted by ID: {n_id_debuts:,} -> by song: {n_song_debuts:,} "
        f"({pct(n_id_debuts - n_song_debuts, n_id_debuts)} were repeat IDs, now removed)",
        "- Songs with the most IDs:",
    ]
    rep += [f"  - {r['title']} - {r['artist']}: {r['n_ids']} IDs" for r in worst]
    rep += ["", "## 2. Label: still in the Top 200 seven chart days after debut\n",
            "| Region | Debuts | Gone next day | Survived 7 days |", "|---|---|---|---|"]
    rep += [f"| {r['region']} | {r['n']:,} | {r['one_day']:.1%} | {r['surv']:.1%} |" for r in focus]
    rep += ["", "## 3. Modeling rows (debuts 2017-2020, label known)\n",
            "| Debut year | Rows | Survival rate | With audio |", "|---|---|---|---|"]
    rep += [f"| {r['debut_year']} | {r['n']:,} | {r['rate']:.1%} | {r['audio']:.1%} |" for r in bal]
    rep += [f"\nTotal modeling rows: {sum(r['n'] for r in bal):,} across "
            f"{model_rows.select('region').distinct().count()} regions.\n",
            "## 4. Market comparison (all regions)\n",
            f"- Calmest market: {rs.iloc[0]['region']} ({rs.iloc[0]['debuts_per_day']:.1f} new songs/day, "
            f"{rs.iloc[0]['week_survival']:.0%} survive a week)",
            f"- Most volatile: {rs.iloc[-1]['region']} ({rs.iloc[-1]['debuts_per_day']:.1f} new songs/day, "
            f"{rs.iloc[-1]['week_survival']:.0%} survive a week)"]
    for reg in FOCUS:
        r = rs[rs.region == reg]
        if len(r):
            r = r.iloc[0]
            rank = (rs.debuts_per_day.rank(ascending=False)[r.name])
            rep.append(f"- {reg}: {r['debuts_per_day']:.1f} new songs/day "
                       f"(#{int(rank)} most volatile of {len(rs)}), {r['week_survival']:.0%} survive a week")
    rep += ["", f"Run time: {(time.time() - t0) / 60:.1f} minutes."]

    DOCS.mkdir(exist_ok=True)
    (DOCS / "features_report.md").write_text("\n".join(rep), encoding="utf-8")
    print("\n".join(rep))
    spark.stop()


if __name__ == "__main__":
    main()
