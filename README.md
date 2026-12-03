# Billboard Hits: Predicting Chart Survival on Spotify's Top 200

COMP 644-20859 · Rana Ashour

**Question:** On the day a song debuts in a Spotify Top 200 chart, can we predict whether it will still be on the chart one week later, and which factors matter most?

An end-to-end big data pipeline: Kaggle → PySpark → Parquet → Spark joins, window functions and feature engineering → Spark MLlib classifiers → Spark Structured Streaming replay → dashboard.

## Architecture

```mermaid
flowchart LR
    A[Kaggle API<br/>Spotify Charts 3.5 GB CSV<br/>+ audio features 111 MB] --> B[01_ingest.py<br/>PySpark: CSV to typed columns]
    B --> C[(Parquet<br/>partitioned by chart + year)]
    C --> D[02_clean_join.py<br/>clean, dedupe, chart-day index,<br/>ID + title/artist joins]
    D --> E[03_eda.py<br/>6 EDA figures]
    D --> F[04_features.py<br/>merge song IDs, survival label,<br/>window-function features]
    F --> G[05_model.py<br/>MLlib: LR, RF, tuned GBT<br/>train 2017-19 / test 2020]
    G --> H[(models/gbt_chart)]
    C --> I[06_stream.py<br/>Structured Streaming replay<br/>of 2020 daily charts]
    H --> I
    E --> J[07_dashboard.py<br/>dashboard.html + final_results.md]
    G --> J
    I --> J
```

## Data sources

| Dataset | Source | Size |
|---|---|---|
| Spotify Charts (Top 200 + Viral 50, daily, 69 regions, 2017-2021) | Kaggle: `dhruvildave/spotify-charts` | 3.48 GB CSV, 26.2M rows |
| Spotify Dataset 1921-2020, 600k+ tracks (audio features) | Kaggle: `yamaerenay/spotify-dataset-19212020-600k-tracks` | 111 MB, 586K tracks |

Data is not committed (GitHub's 100 MB limit). `01_ingest.py` downloads it with the Kaggle API.

## Setup (Windows)

1. Install Python 3.11, Java 17 (Temurin) and Git. Hadoop `winutils.exe` is needed for Spark to write files on Windows (see `scripts/check_setup.py`).
2. In the project folder:
   ```powershell
   python -m venv .venv
   .venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
3. Put your Kaggle API key at `%USERPROFILE%\.kaggle\kaggle.json`.

## Run order

```powershell
python scripts\01_ingest.py        # download + CSV -> Parquet
python scripts\02_clean_join.py    # clean, join audio features, song summary
python scripts\03_eda.py           # EDA figures 1-6
python scripts\04_features.py      # merge IDs per song, label, features
python scripts\05_model.py         # train + evaluate models (add --quick to skip tuning)
python scripts\06_stream.py        # streaming replay (--days 90 --delay 0.5)
python scripts\07_dashboard.py     # docs\dashboard.html + docs\final_results.md
```

Outputs land in `docs/` (reports, figures, dashboard) and `models/`.

## Design decisions

- **Parquet, partitioned by chart and year:** columnar storage cut 3.6 GB of CSV to about 608 MB, and Spark skips the Viral 50 folders entirely when it filters on `chart = top200`.
- **Chart days, not calendar days:** 63 of 69 regions have missing scrape days, so runs and the 7-day label are counted in chart days.
- **One key per song:** album versions and re-releases get new Spotify IDs, so every ID is merged under cleaned title + lead artist before counting debuts.
- **No leakage:** features use only debut-day information; an artist's track record only counts earlier songs whose outcome was already known; train/test split by debut year.
- **Streaming:** Spark Structured Streaming file source with one chart day per micro-batch, plus a stream-static join to score debuts with the trained model.

## Tech stack

Python 3.11 · Apache Spark 3.5 (PySpark, Spark SQL, MLlib, Structured Streaming) · Apache Parquet · pandas · matplotlib · Kaggle API · Git/GitHub
