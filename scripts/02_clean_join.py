"""
Week 2, part 1: clean the Top 200 rows, join them to the audio features,
and build one summary row per song per region.

Reads   data/parquet/charts   (only the chart=top200 folders)
        data/parquet/tracks
Writes  data/parquet/top200_clean    one row per region + date + song, partitioned by year
        data/parquet/track_matches   charted track_id -> audio features, with how it matched
        data/parquet/song_summary    one row per region + song (the table EDA uses)
        docs/join_report.md          numbers for your report and slides

Run from the project folder:   python scripts\\02_clean_join.py
"""
import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parents[1]
PQ = ROOT / "data" / "parquet"
DOCS = ROOT / "docs"

AUDIO_COLS = ["danceability", "energy", "loudness", "speechiness", "acousticness",
              "instrumentalness", "liveness", "valence", "tempo"]
TRACK_COLS = ["popularity", "duration_ms", "explicit", "release_year",
              "key", "mode", "time_signature"] + AUDIO_COLS
FOCUS = ["Global", "United States"]


# --------------------------------------------------------------- text helpers
def norm_text(col):
    """Lowercase, keep only letters/digits (any language), collapse spaces."""
    c = F.regexp_replace(F.lower(col), r"[^\p{L}\p{N}]+", " ")
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def norm_title(col):
    """Drop '(feat. X)' / '[with Y]' / ' - feat. Z' so both datasets agree."""
    c = F.lower(col)
    c = F.regexp_replace(c, r"[\(\[][^\)\]]*\b(feat|ft|with|featuring)\b[^\)\]]*[\)\]]", " ")
    c = F.regexp_replace(c, r"\s-\s*(feat|ft|featuring)\b.*$", " ")
    return norm_text(c)


def first_artist(col):
    """The tracks file stores artists like  ['Ed Sheeran', 'Justin Bieber']
    or  ["Guns N' Roses"]  -> return the first name."""
    return F.regexp_extract(col, r"""^\[\s*(['"])(.*?)\1\s*[,\]]""", 2)


def pct(a, b):
    return f"{a / b:.1%}" if b else "n/a"


# ----------------------------------------------------------------------- main
def main():
    t0 = time.time()
    spark = get_spark("BillboardHits-CleanJoin")
    rep = [f"# Week 2: cleaning and join report\n\nGenerated {datetime.now():%Y-%m-%d %H:%M}.\n"]

    # =============================================================== 1. CLEAN
    # Filtering on the partition column means Spark never opens the viral50 folders.
    raw = (spark.read.parquet(str(PQ / "charts"))
           .filter(F.col("chart") == "top200")
           .select("region", "date", "rank", "track_id", "title", "artist", "streams", "trend"))
    n_raw = raw.count()

    valid = raw.filter(F.col("date").isNotNull()
                       & F.col("rank").between(1, 200)
                       & F.col("track_id").isNotNull() & (F.col("track_id") != ""))
    n_valid = valid.count()

    # Same song listed twice on the same chart day: keep its best rank.
    w_dup = Window.partitionBy("region", "date", "track_id").orderBy("rank")
    dedup = (valid.withColumn("_rn", F.row_number().over(w_dup))
                  .filter("_rn = 1").drop("_rn"))
    n_dedup = dedup.count()

    # Chart-day index per region. Some regions are missing whole days in the
    # scrape; counting *chart days* instead of calendar days means a missing
    # day doesn't look like every song fell off the chart.
    region_days = (dedup.select("region", "date").distinct()
                   .withColumn("day_idx", F.row_number().over(
                       Window.partitionBy("region").orderBy("date"))))
    bounds = region_days.groupBy("region").agg(
        F.min("date").alias("region_first"), F.max("date").alias("region_last"),
        F.max("day_idx").alias("region_days"))

    clean = (dedup.join(F.broadcast(region_days), ["region", "date"])
                  .withColumn("year", F.year("date")))
    (clean.repartition("year").write.mode("overwrite")
          .partitionBy("year").parquet(str(PQ / "top200_clean")))
    clean = spark.read.parquet(str(PQ / "top200_clean"))

    gaps = (bounds.withColumn("calendar_days",
                              F.datediff("region_last", "region_first") + 1)
                  .withColumn("missing_days", F.col("calendar_days") - F.col("region_days")))
    gap_rows = gaps.filter(F.col("region").isin(FOCUS)).orderBy("region").collect()
    n_regions_gappy = gaps.filter("missing_days > 0").count()
    n_regions = gaps.count()

    rep += [
        "## 1. Cleaning (Top 200 only)\n",
        f"- Top 200 rows read: {n_raw:,}",
        f"- Dropped for bad rank, date or track ID: {n_raw - n_valid:,}",
        f"- Duplicate song-on-same-day rows removed: {n_valid - n_dedup:,}",
        f"- Clean rows: {n_dedup:,}",
        f"- Regions with at least one missing chart day: {n_regions_gappy} of {n_regions}",
    ]
    for r in gap_rows:
        rep.append(f"  - {r['region']}: {r['region_first']} to {r['region_last']}, "
                   f"{r['missing_days']} missing day(s)")
    rep.append("\nRuns are counted in chart days, so a missing scrape day does not "
               "count as a song falling off.\n")

    # ================================================================ 2. JOIN
    tracks = spark.read.parquet(str(PQ / "tracks"))

    # One row per charted song ID, with a title/artist for the fallback match.
    charted = clean.groupBy("track_id").agg(F.max("title").alias("title"),
                                            F.max("artist").alias("artist"))
    n_charted = charted.count()

    # Step A: exact Spotify ID match. Shrink the tracks table to IDs that charted
    # first (a semi join), so the join only moves tens of thousands of rows.
    exact = (tracks.join(charted.select("track_id"), "track_id", "left_semi")
                   .select("track_id", *TRACK_COLS)
                   .withColumn("feature_track_id", F.col("track_id"))
                   .withColumn("match_type", F.lit("id")))
    exact = F.broadcast(exact)

    # Step B: for IDs that did not match, try title + first artist. The same song
    # often has several IDs (single vs album version, regional releases).
    unmatched = charted.join(exact.select("track_id"), "track_id", "left_anti")
    left = (unmatched.withColumn("n_title", norm_title("title"))
                     .withColumn("n_artist", norm_text("artist")))
    right = (tracks.select(F.col("track_id").alias("feature_track_id"), "name", "artists",
                           "release_date", *TRACK_COLS)
                   .withColumn("n_title", norm_title("name"))
                   .withColumn("n_first", norm_text(first_artist("artists")))
                   .filter((F.col("n_title") != "") & (F.col("n_first") != "")))
    cand = (left.join(right, "n_title")
                # chart artist text starts with the track's first artist, as a whole word
                .filter((F.col("n_artist") == F.col("n_first"))
                        | F.col("n_artist").startswith(F.concat("n_first", F.lit(" ")))))
    # Several candidates? Keep the most popular, then the newest release.
    w_best = Window.partitionBy("track_id").orderBy(F.desc("popularity"),
                                                   F.desc("release_date"))
    fallback = (cand.withColumn("_rn", F.row_number().over(w_best)).filter("_rn = 1")
                    .select("track_id", *TRACK_COLS, "feature_track_id")
                    .withColumn("match_type", F.lit("title_artist")))

    matches = exact.unionByName(fallback)
    matches.coalesce(1).write.mode("overwrite").parquet(str(PQ / "track_matches"))
    matches = spark.read.parquet(str(PQ / "track_matches"))

    by_type = {r["match_type"]: r["count"] for r in matches.groupBy("match_type").count().collect()}
    n_id, n_fb = by_type.get("id", 0), by_type.get("title_artist", 0)

    # Coverage weighted by chart rows (a song that charted 300 days counts 300 times)
    cov = (clean.join(matches.select("track_id", "match_type"), "track_id", "left")
                .groupBy("region")
                .agg(F.count("*").alias("rows"),
                     F.sum(F.col("match_type").isNotNull().cast("int")).alias("rows_matched"))
                .filter(F.col("region").isin(FOCUS)).orderBy("region").collect())

    rep += [
        "## 2. Joining charts to audio features\n",
        f"- Distinct charted song IDs (Top 200): {n_charted:,}",
        f"- Matched by Spotify ID: {n_id:,} ({pct(n_id, n_charted)})",
        f"- Extra matches by title + first artist: {n_fb:,} ({pct(n_fb, n_charted)})",
        f"- Total with audio features: {n_id + n_fb:,} ({pct(n_id + n_fb, n_charted)})",
        "- Share of chart rows covered (long-running hits count more):",
    ]
    for r in cov:
        rep.append(f"  - {r['region']}: {pct(r['rows_matched'], r['rows'])}")
    rep.append("\nThe audio dataset ends around 2020-2021 releases, so coverage drops for "
               "2021 debuts (see figures/fig3).\n")

    # ======================================================= 3. SONG SUMMARY
    w_song = Window.partitionBy("region", "track_id").orderBy("day_idx")
    w_all = Window.partitionBy("region", "track_id")
    runs = (clean
            .withColumn("prev_idx", F.lag("day_idx").over(w_song))
            .withColumn("new_run", F.when(F.col("prev_idx").isNull()
                                          | (F.col("day_idx") - F.col("prev_idx") > 1), 1)
                                    .otherwise(0))
            .withColumn("run_id", F.sum("new_run").over(
                w_song.rowsBetween(Window.unboundedPreceding, 0)))
            .withColumn("debut_idx", F.min("day_idx").over(w_all))
            .withColumn("days_since_debut", F.col("day_idx") - F.col("debut_idx")))

    summary = (runs.groupBy("region", "track_id").agg(
        F.max("title").alias("title"),
        F.max("artist").alias("artist"),
        F.min("date").alias("debut_date"),
        F.max("date").alias("last_date"),
        F.min("debut_idx").alias("debut_idx"),
        F.min_by("rank", "day_idx").alias("debut_rank"),
        F.min_by("streams", "day_idx").alias("debut_streams"),
        F.min("rank").alias("peak_rank"),
        F.count("*").alias("days_on_chart"),
        F.max("run_id").alias("n_runs"),
        F.sum((F.col("run_id") == 1).cast("int")).alias("first_run_days"),
        F.max((F.col("days_since_debut") == 7).cast("int")).alias("_day7"),
        F.sum("streams").alias("total_streams"),
    ))

    summary = (summary.join(F.broadcast(bounds), "region")
        # already on the chart when the data starts: we never saw its real debut
        .withColumn("left_censored", F.col("debut_date") == F.col("region_first"))
        # debuted less than 7 chart days before the data ends: can't know day 7 yet
        .withColumn("right_censored", F.col("debut_idx") + 7 > F.col("region_days"))
        # PRELIMINARY label for EDA only (the real label is defined in week 3):
        # is the song in this region's Top 200 exactly 7 chart days after its debut?
        .withColumn("on_chart_day7", F.when(F.col("right_censored"), None)
                                      .otherwise(F.col("_day7")))
        .drop("_day7", "region_first", "region_last", "region_days")
        .join(matches, "track_id", "left")
        .withColumn("has_audio", F.col("match_type").isNotNull())
        .withColumn("debut_year", F.year("debut_date")))

    summary.repartition(8).write.mode("overwrite").parquet(str(PQ / "song_summary"))
    s = spark.read.parquet(str(PQ / "song_summary"))

    n_songs = s.count()
    focus = (s.filter(F.col("region").isin(FOCUS) & ~F.col("left_censored"))
              .groupBy("region").agg(
                  F.count("*").alias("songs"),
                  F.sum(F.col("has_audio").cast("int")).alias("with_audio"),
                  F.avg((F.col("first_run_days") == 1).cast("int")).alias("one_day"),
                  F.avg("on_chart_day7").alias("day7"))
              .orderBy("region").collect())

    rep += [
        "## 3. Song summary table\n",
        f"- Rows (one per region + song): {n_songs:,}, columns: {len(s.columns)}",
        "- Songs that debuted after the data starts:",
    ]
    for r in focus:
        rep.append(f"  - {r['region']}: {r['songs']:,} songs, {pct(r['with_audio'], r['songs'])} "
                   f"with audio features, {r['one_day']:.1%} lasted one day in their first run, "
                   f"{r['day7']:.1%} on the chart 7 days after debut")
    rep += ["", "```", s._jdf.schema().treeString(), "```\n",
            f"Total run time: {(time.time() - t0) / 60:.1f} minutes."]

    DOCS.mkdir(exist_ok=True)
    (DOCS / "join_report.md").write_text("\n".join(rep), encoding="utf-8")
    print("\n".join(rep))
    print(f"\nSaved {DOCS / 'join_report.md'}")
    spark.stop()


if __name__ == "__main__":
    main()
