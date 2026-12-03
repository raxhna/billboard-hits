"""
Quick check: how many "debuts" are really a song that already charted
under a different Spotify ID (album version, re-release, etc.)?

Run from the project folder:   python scripts\\check_id_splits.py
"""
from pathlib import Path
from pyspark.sql import Window, functions as F
from spark_session import get_spark

PQ = Path(__file__).resolve().parents[1] / "data" / "parquet"
FOCUS = ["Global", "United States"]


def norm_text(col):
    c = F.regexp_replace(F.lower(col), r"[^\p{L}\p{N}]+", " ")
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def norm_title(col):
    c = F.lower(col)
    c = F.regexp_replace(c, r"[\(\[][^\)\]]*\b(feat|ft|with|featuring)\b[^\)\]]*[\)\]]", " ")
    c = F.regexp_replace(c, r"\s-\s*(feat|ft|featuring)\b.*$", " ")
    return norm_text(c)


spark = get_spark("BillboardHits-IdCheck")
s = spark.read.parquet(str(PQ / "song_summary")).filter(F.col("region").isin(FOCUS))

# Same song = same cleaned title + same lead artist (whole artist string's first words)
s = s.withColumn("song_key", F.concat_ws("|", norm_title("title"),
                                          norm_text(F.split("artist", ", ").getItem(0))))
w = Window.partitionBy("region", "song_key").orderBy("debut_idx", "track_id")
s = (s.withColumn("id_number", F.row_number().over(w))
      .withColumn("ids_for_song", F.count("*").over(Window.partitionBy("region", "song_key"))))

d = s.filter(~F.col("left_censored"))
res = (d.groupBy("region").agg(
        F.count("*").alias("debuts"),
        F.sum((F.col("id_number") > 1).cast("int")).alias("repeat_ids"),
        F.avg((F.col("first_run_days") == 1).cast("int")).alias("one_day_all"),
        F.avg(F.when(F.col("id_number") == 1, (F.col("first_run_days") == 1).cast("int")))
         .alias("one_day_first_id"),
        F.avg(F.when(F.col("id_number") == 1, F.col("on_chart_day7"))).alias("day7_first_id"),
        F.avg("on_chart_day7").alias("day7_all"))
      .orderBy("region").collect())

for r in res:
    print(f"\n{r['region']}: {r['debuts']:,} debuts, {r['repeat_ids']:,} "
          f"({r['repeat_ids'] / r['debuts']:.1%}) are a song that already charted under another ID")
    print(f"  one-day share:  all IDs {r['one_day_all']:.1%}  ->  first ID per song {r['one_day_first_id']:.1%}")
    print(f"  day-7 survival: all IDs {r['day7_all']:.1%}  ->  first ID per song {r['day7_first_id']:.1%}")

print("\nExamples (Global, songs with 2+ IDs):")
(s.filter((F.col("region") == "Global") & (F.col("ids_for_song") > 1))
  .orderBy(F.desc("ids_for_song"), "song_key", "id_number")
  .select("title", "artist", "track_id", "debut_date", "debut_rank", "days_on_chart")
  .show(15, truncate=35))
spark.stop()
