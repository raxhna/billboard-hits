"""
One place to create the SparkSession, so every script and notebook gets the
same settings (and the same Windows fixes).

Usage:
    from spark_session import get_spark
    spark = get_spark()
"""
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def get_spark(app_name: str = "BillboardHits", driver_memory: str = "4g") -> SparkSession:
    # Windows fix 1: make Spark's worker processes use this exact Python.
    # Without it you often get "Python worker failed to connect back".
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Windows fix 2: Spark needs winutils.exe + hadoop.dll to write files on Windows.
    # If HADOOP_HOME isn't set but C:\hadoop exists, use it.
    if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
        hadoop = Path("C:/hadoop")
        if (hadoop / "bin" / "winutils.exe").exists():
            os.environ["HADOOP_HOME"] = str(hadoop)
            os.environ["PATH"] = str(hadoop / "bin") + os.pathsep + os.environ["PATH"]

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")                              # use every CPU core on the laptop
        .config("spark.driver.memory", driver_memory)    # try 6g if your laptop has 16 GB RAM
        .config("spark.sql.shuffle.partitions", "16")    # the default of 200 is overkill on one machine
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
