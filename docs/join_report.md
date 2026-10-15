# Week 2: cleaning and join report

Generated 2026-10-14 20:19.

## 1. Cleaning (Top 200 only)

- Top 200 rows read: 20,321,904
- Dropped for bad rank, date or track ID: 0
- Duplicate song-on-same-day rows removed: 0
- Clean rows: 20,321,904
- Regions with at least one missing chart day: 63 of 69
  - Global: 2017-01-01 to 2021-12-20, 4 missing day(s)
  - United States: 2017-01-01 to 2021-12-31, 5 missing day(s)

Runs are counted in chart days, so a missing scrape day does not count as a song falling off.

## 2. Joining charts to audio features

- Distinct charted song IDs (Top 200): 118,835
- Matched by Spotify ID: 32,348 (27.2%)
- Extra matches by title + first artist: 12,079 (10.2%)
- Total with audio features: 44,427 (37.4%)
- Share of chart rows covered (long-running hits count more):
  - Global: 89.6%
  - United States: 84.6%

The audio dataset ends around 2020-2021 releases, so coverage drops for 2021 debuts (see figures/fig3).

## 3. Song summary table

- Rows (one per region + song): 368,213, columns: 37
- Songs that debuted after the data starts:
  - Global: 7,349 songs, 57.7% with audio features, 32.1% lasted one day in their first run, 46.0% on the chart 7 days after debut
  - United States: 9,103 songs, 44.7% with audio features, 30.3% lasted one day in their first run, 39.3% on the chart 7 days after debut

```
root
 |-- track_id: string (nullable = true)
 |-- region: string (nullable = true)
 |-- title: string (nullable = true)
 |-- artist: string (nullable = true)
 |-- debut_date: date (nullable = true)
 |-- last_date: date (nullable = true)
 |-- debut_idx: integer (nullable = true)
 |-- debut_rank: integer (nullable = true)
 |-- debut_streams: long (nullable = true)
 |-- peak_rank: integer (nullable = true)
 |-- days_on_chart: long (nullable = true)
 |-- n_runs: long (nullable = true)
 |-- first_run_days: long (nullable = true)
 |-- total_streams: long (nullable = true)
 |-- left_censored: boolean (nullable = true)
 |-- right_censored: boolean (nullable = true)
 |-- on_chart_day7: integer (nullable = true)
 |-- popularity: integer (nullable = true)
 |-- duration_ms: long (nullable = true)
 |-- explicit: integer (nullable = true)
 |-- release_year: integer (nullable = true)
 |-- key: integer (nullable = true)
 |-- mode: integer (nullable = true)
 |-- time_signature: integer (nullable = true)
 |-- danceability: double (nullable = true)
 |-- energy: double (nullable = true)
 |-- loudness: double (nullable = true)
 |-- speechiness: double (nullable = true)
 |-- acousticness: double (nullable = true)
 |-- instrumentalness: double (nullable = true)
 |-- liveness: double (nullable = true)
 |-- valence: double (nullable = true)
 |-- tempo: double (nullable = true)
 |-- feature_track_id: string (nullable = true)
 |-- match_type: string (nullable = true)
 |-- has_audio: boolean (nullable = true)
 |-- debut_year: integer (nullable = true)

```

Total run time: 1.4 minutes.