"""
Week 1 sanity check. Run from the repo root:
    python scripts/check_setup.py
Every line should say OK. If one says FAIL, the detail tells you what to fix.
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

all_ok = True


def report(label, passed, detail=""):
    global all_ok
    all_ok = all_ok and passed
    print(f"[{'OK  ' if passed else 'FAIL'}] {label}  ({detail})")


# 1. Python
v = sys.version_info
report("Python 3.9 to 3.12", (3, 9) <= (v.major, v.minor) <= (3, 12), f"found {v.major}.{v.minor}")

# 2. Java
if shutil.which("java"):
    first = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    m = re.search(r'version "(\d+)(?:\.(\d+))?', first)
    major = (int(m.group(2)) if m and m.group(1) == "1" else int(m.group(1))) if m else 0
    report("Java 8, 11 or 17", major in (8, 11, 17), first)
else:
    report("Java on PATH", False, "java not found: install Temurin 17, then reopen the terminal")
report("JAVA_HOME set", bool(os.environ.get("JAVA_HOME")), os.environ.get("JAVA_HOME", "not set"))

# 3. Windows only: winutils
if os.name == "nt":
    hh = os.environ.get("HADOOP_HOME", r"C:\hadoop")
    report("winutils.exe present", os.path.exists(os.path.join(hh, "bin", "winutils.exe")), hh)
    report("hadoop.dll present", os.path.exists(os.path.join(hh, "bin", "hadoop.dll")), hh)

# 4. The real test: start Spark, write Parquet, read it back
try:
    import pyspark
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from spark_session import get_spark

    spark = get_spark("SetupCheck", "1g")
    tmp = os.path.join(tempfile.mkdtemp(), "check.parquet")
    spark.createDataFrame([(1, "hello"), (2, "spark")], ["id", "word"]).write.parquet(tmp)
    n = spark.read.parquet(tmp).count()
    report("Spark writes and reads Parquet", n == 2, f"pyspark {pyspark.__version__}")
    spark.stop()
except Exception as e:
    report("Spark writes and reads Parquet", False, f"{type(e).__name__}: {str(e)[:300]}")

# 5. Kaggle credentials
kj = os.path.join(os.path.expanduser("~"), ".kaggle", "kaggle.json")
has_key = os.path.exists(kj) or any(os.environ.get(k) for k in ("KAGGLE_API_TOKEN", "KAGGLE_KEY"))
report("Kaggle credentials found", has_key, kj if os.path.exists(kj) else "see step 6")

print("\nAll good. You're ready to download the data." if all_ok
      else "\nFix the FAIL lines, close and reopen the terminal, and run this again.")
