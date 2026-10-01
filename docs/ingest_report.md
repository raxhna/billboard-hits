# Ingestion report

Generated 2026-09-30 23:04.

## Spotify Charts (Top 200 + Viral 50)

- Raw CSV: 3,483 MB, 26,173,514 rows
- Parquet: 608 MB, 26,173,514 rows, 11 columns
- Dates: 2017-01-01 to 2021-12-31
- Regions: 70, distinct track IDs: 217,704
- Rows per chart: top200 20,321,904, viral50 5,851,610
- Nulls: {'rank': 0, 'date': 0, 'streams': 5851610, 'track_id': 0}  (streams is expected to be null for viral50)
- Rows with no track ID in the URL: 0

```
root
 |-- title: string (nullable = true)
 |-- artist: string (nullable = true)
 |-- rank: integer (nullable = true)
 |-- date: date (nullable = true)
 |-- region: string (nullable = true)
 |-- trend: string (nullable = true)
 |-- streams: long (nullable = true)
 |-- url: string (nullable = true)
 |-- track_id: string (nullable = true)
 |-- chart: string (nullable = true)
 |-- year: integer (nullable = true)

```

## Spotify Dataset 1921-2020 (audio features)

- Raw CSV: 111 MB, 586,672 rows
- Parquet: 44 MB, 586,672 rows, 20 columns
- Release years: 1900 to 2021
- Duplicate track IDs: 0
- Rows where tempo failed to parse: 0

```
root
 |-- track_id: string (nullable = true)
 |-- name: string (nullable = true)
 |-- artists: string (nullable = true)
 |-- popularity: integer (nullable = true)
 |-- duration_ms: long (nullable = true)
 |-- explicit: integer (nullable = true)
 |-- release_date: string (nullable = true)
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

```

## First look at the join (full join is week 2)

- 44,528 of 217,704 charted track IDs (20.5%) have audio features.

Total run time: 1.2 minutes.