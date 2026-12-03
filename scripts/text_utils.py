"""
Shared helpers for the week 3+ scripts: project paths and the text cleaning
used to give every song one key, no matter how many Spotify IDs it has.

Same rules as 02_clean_join.py, so matches stay consistent.
"""
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
PQ = ROOT / "data" / "parquet"
DOCS = ROOT / "docs"
FIGS = DOCS / "figures"
MODELS = ROOT / "models"

FOCUS = ["Global", "United States"]
AUDIO_COLS = ["danceability", "energy", "loudness", "speechiness", "acousticness",
              "instrumentalness", "liveness", "valence", "tempo"]
GREEN, BLACK, GREY = "#1DB954", "#191414", "#9AA09C"


def norm_text(col):
    """Lowercase, keep only letters/digits (any language), collapse spaces."""
    c = F.regexp_replace(F.lower(col), r"[^\p{L}\p{N}]+", " ")
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def norm_title(col):
    """Drop '(feat. X)' / '[with Y]' / ' - feat. Z' so versions of a song agree."""
    c = F.lower(col)
    c = F.regexp_replace(c, r"[\(\[][^\)\]]*\b(feat|ft|with|featuring)\b[^\)\]]*[\)\]]", " ")
    c = F.regexp_replace(c, r"\s-\s*(feat|ft|featuring)\b.*$", " ")
    return norm_text(c)


def lead_artist_key(col):
    """Text before the first ', ' in the chart's artist field, cleaned.
    ("Tyler, The Creator" becomes "tyler" - not pretty, but the same for every
    one of his songs, which is all a grouping key needs.)"""
    return norm_text(F.split(col, ", ").getItem(0))


def song_key(title_col, artist_col):
    """One key per song: cleaned title + lead artist.
    'What Lovers Do (feat. SZA)' by 'Maroon 5' and 'What Lovers Do' by
    'Maroon 5, SZA' both become 'what lovers do|maroon 5'."""
    return F.concat_ws("|", norm_title(title_col), lead_artist_key(artist_col))


def pct(a, b):
    return f"{a / b:.1%}" if b else "n/a"
