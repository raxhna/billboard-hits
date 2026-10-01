"""
Week 1 ingestion job: raw Kaggle CSVs  ->  typed, columnar Parquet.

Run from the repo root (after the Kaggle downloads finish):
    python scripts/01_ingest.py

Reads:   data/raw/charts.csv   (Spotify Charts, ~3.5 GB)
         data/raw/tracks.csv   (Spotify Dataset 1921-2020, ~600k tracks)
Writes:  data/parquet/charts/  (partitioned by chart and year)
         data/parquet/tracks/
         docs/ingest_report.md (row counts, schemas, data-quality checks)
"""
import os
import sys
import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from spark_session import get_spark  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
OUT = ROOT / "data" / "parquet"
DOCS = ROOT / "docs"

AUDIO_COLS = ["danceability", "energy", "loudness", "speechiness", "acousticness",
              "instrumentalness", "liveness", "valence", "tempo"]


def folder_mb(path: Path) -> float:
    if path.is_file():
        return path.stat().st_size / 1e6
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 1e6


def find_csv(name: str) -> Path:
    hits = list(RAW.rglob(name))
    if not hits:
        found = [p.name for p in RAW.rglob("*.csv")]
        sys.exit(f"Could not find {name} under {RAW}. CSVs found: {found or 'none'}. "
                 "Did the Kaggle download finish and unzip?")
    return hits[0]


def schema_text(df) -> str:
    return df._jdf.schema().treeString()


def main():
    t0 = time.time()
    spark = get_spark("BillboardHits-Ingest")
    report = [f"# Ingestion report\n\nGenerated {datetime.now():%Y-%m-%d %H:%M}.\n"]

    # ------------------------------------------------------------------ charts
    charts_csv = find_csv("charts.csv")
    print(f"Reading {charts_csv} ...")
    raw_charts = (spark.read
                  .option("header", True)
                  .option("quote", '"')
                  .option("escape", '"')      # song titles contain quotes and commas
                  .csv(str(charts_csv)))      # everything as string first; we cast below

    charts = (raw_charts
              .select(
                  F.col("title"),
                  F.col("artist"),
                  F.col("rank").cast("int").alias("rank"),
                  F.to_date("date", "yyyy-MM-dd").alias("date"),
                  F.col("region"),
                  F.col("chart"),
                  F.col("trend"),
                  F.col("streams").cast("double").cast("long").alias("streams"),
                  F.col("url"),
                  # The join key for next week: open.spotify.com/track/<id>
                  F.regexp_extract("url", r"track/([A-Za-z0-9]+)", 1).alias("track_id"))
              .withColumn("year", F.year("date")))

    print("Writing charts to Parquet (the slow part, usually 5-15 minutes) ...")
    (charts.repartition("chart", "year")       # one tidy set of files per partition
           .write.mode("overwrite")
           .partitionBy("chart", "year")
           .parquet(str(OUT / "charts")))

    # Re-read from Parquet: this is how every later week will load the data
    c = spark.read.parquet(str(OUT / "charts"))
    n_raw = raw_charts.count()
    n = c.count()
    stats = c.agg(F.min("date").alias("first"), F.max("date").alias("last"),
                  F.countDistinct("region").alias("regions"),
                  F.countDistinct("track_id").alias("tracks")).first()
    nulls = c.select([F.sum(F.col(x).isNull().cast("int")).alias(x)
                      for x in ["rank", "date", "streams", "track_id"]]).first().asDict()
    blank_ids = c.filter(F.col("track_id") == "").count()
    by_chart = c.groupBy("chart").count().orderBy("chart").collect()

    report += [
        "## Spotify Charts (Top 200 + Viral 50)\n",
        f"- Raw CSV: {folder_mb(charts_csv):,.0f} MB, {n_raw:,} rows",
        f"- Parquet: {folder_mb(OUT / 'charts'):,.0f} MB, {n:,} rows, {len(c.columns)} columns",
        f"- Dates: {stats['first']} to {stats['last']}",
        f"- Regions: {stats['regions']}, distinct track IDs: {stats['tracks']:,}",
        "- Rows per chart: " + ", ".join(f"{r['chart']} {r['count']:,}" for r in by_chart),
        f"- Nulls: {nulls}  (streams is expected to be null for viral50)",
        f"- Rows with no track ID in the URL: {blank_ids:,}\n",
        "```", schema_text(c), "```\n",
    ]

    # ------------------------------------------------------------------ tracks
    tracks_csv = find_csv("tracks.csv")
    print(f"Reading {tracks_csv} ...")
    raw_tracks = (spark.read
                  .option("header", True)
                  .option("quote", '"')
                  .option("escape", '"')
                  .option("multiLine", True)   # a few names contain line breaks
                  .csv(str(tracks_csv)))

    tracks = raw_tracks.select(
        F.col("id").alias("track_id"),
        F.col("name"),
        F.col("artists"),
        F.col("popularity").cast("int"),
        F.col("duration_ms").cast("long"),
        F.col("explicit").cast("int"),
        F.col("release_date"),
        F.substring("release_date", 1, 4).cast("int").alias("release_year"),
        F.col("key").cast("int"),
        F.col("mode").cast("int"),
        F.col("time_signature").cast("int"),
        *[F.col(x).cast("double") for x in AUDIO_COLS],
    )

    print("Writing tracks to Parquet ...")
    tracks.coalesce(4).write.mode("overwrite").parquet(str(OUT / "tracks"))

    t = spark.read.parquet(str(OUT / "tracks"))
    n_t = t.count()
    dupes = n_t - t.select("track_id").distinct().count()
    bad_tempo = t.filter(F.col("tempo").isNull()).count()
    yrs = t.agg(F.min("release_year"), F.max("release_year")).first()

    report += [
        "## Spotify Dataset 1921-2020 (audio features)\n",
        f"- Raw CSV: {folder_mb(tracks_csv):,.0f} MB, {raw_tracks.count():,} rows",
        f"- Parquet: {folder_mb(OUT / 'tracks'):,.0f} MB, {n_t:,} rows, {len(t.columns)} columns",
        f"- Release years: {yrs[0]} to {yrs[1]}",
        f"- Duplicate track IDs: {dupes:,}",
        f"- Rows where tempo failed to parse: {bad_tempo:,}\n",
        "```", schema_text(t), "```\n",
    ]

    # ---------------------------------------------------- quick match preview
    matched = (c.select("track_id").distinct()
                .join(t.select("track_id").distinct(), "track_id").count())
    report += [
        "## First look at the join (full join is week 2)\n",
        f"- {matched:,} of {stats['tracks']:,} charted track IDs "
        f"({matched / max(stats['tracks'], 1):.1%}) have audio features.\n",
        f"Total run time: {(time.time() - t0) / 60:.1f} minutes.",
    ]

    DOCS.mkdir(exist_ok=True)
    (DOCS / "ingest_report.md").write_text("\n".join(report), encoding="utf-8")
    print("\n".join(report))
    print(f"\nSaved {DOCS / 'ingest_report.md'}")
    spark.stop()


if __name__ == "__main__":
    main()
