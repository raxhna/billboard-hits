# Billboard Hits: Predicting Sustained Chart Presence on Spotify's Top 200

COMP 644 Big Data project, Rana Ashour.

Given a song's audio characteristics and its early chart performance, can we predict whether it will still be in the Top 200 a week later, and which factors matter most?

## Pipeline

Kaggle API → raw CSV → **PySpark** cleaning and typing → **Parquet** (columnar storage) → Spark joins and window functions → **Kafka** streaming simulation → **Spark MLlib** classifier → dashboard and report.

*(Architecture diagram: added in week 10.)*

## Datasets

| Dataset | Source | Size |
|---|---|---|
| Spotify Charts (Top 200 + Viral 50, daily, 2017–2021) | https://www.kaggle.com/datasets/dhruvildave/spotify-charts | ~3.5 GB |
| Spotify Dataset 1921–2020, 600k+ tracks (audio features) | https://www.kaggle.com/datasets/yamaerenay/spotify-dataset-19212020-600k-tracks | ~110 MB |

Data is not stored in this repo (GitHub's 100 MB file limit). The commands below re-download it.

## Setup (Windows)

Requires Python 3.11, Java 17 (Temurin), Git, and `winutils.exe` + `hadoop.dll` in `C:\hadoop\bin` with `HADOOP_HOME=C:\hadoop`.

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python scripts\check_setup.py

kaggle datasets download -d dhruvildave/spotify-charts -p data/raw --unzip
kaggle datasets download -d yamaerenay/spotify-dataset-19212020-600k-tracks -p data/raw --unzip
python scripts\01_ingest.py
```

## Storage and schema decisions

- **Parquet over CSV.** Columnar and compressed, so Spark reads only the columns a query needs. See `docs/ingest_report.md` for the size comparison.
- **Explicit types.** Columns are read as text and cast deliberately (`rank` int, `date` date, `streams` long, audio features double) instead of relying on `inferSchema`, which costs an extra full pass over 3.5 GB and can guess wrong.
- **`track_id` extracted from the chart URL** (`open.spotify.com/track/<id>`) at ingestion, so it is ready as the join key to the audio-features table.
- **Charts partitioned by `chart` and `year`.** Almost every query filters to Top 200 only, and the model uses 2017–2020, so Spark can skip whole folders.
- **Tracks left unpartitioned.** At ~600k rows it is small enough that partitioning would only create overhead.

## Repo layout

```
scripts/spark_session.py   shared SparkSession with Windows fixes
scripts/check_setup.py     environment sanity check
scripts/01_ingest.py       CSV → Parquet ingestion + data report
docs/ingest_report.md      row counts, schemas, quality checks (generated)
```
