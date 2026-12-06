"""
Étape C — Vérifie que PySpark + Delta Lake fonctionnent en local.

1. Crée une SparkSession avec Delta Lake activé
2. Lit un Parquet Bronze BTS et affiche 5 vols
3. Écrit ces vols dans une petite table Delta temporaire, la relit, puis la supprime

Usage : python scripts/test_spark.py
"""
import os
import shutil
import sys
from pathlib import Path

# Utiliser le PySpark du venv (3.5.3) et non une éventuelle installation Spark
# système (ex. C:\spark) déclarée via SPARK_HOME : même version pour tout le trinôme.
os.environ.pop("SPARK_HOME", None)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from delta import configure_spark_with_delta_pip  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
BRONZE_FILE = ROOT / "data" / "bronze" / "bts" / "ontime_2023_01.parquet"
DELTA_TEST_DIR = ROOT / "data" / "_test_delta"


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("test_spark")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "8")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def main() -> int:
    if not BRONZE_FILE.exists():
        print(f"ERREUR : fichier introuvable {BRONZE_FILE}. Lance d'abord scripts/ingest_bts.py")
        return 1

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    print(f"SparkSession créée — Spark {spark.version}, master {spark.sparkContext.master}")

    # 1. Lecture Parquet Bronze
    df = spark.read.parquet(str(BRONZE_FILE))
    print(f"\nFichier lu : {BRONZE_FILE.name} — {df.count():,} vols, {len(df.columns)} colonnes")
    cols = ["FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline",
            "Origin", "Dest", "CRSDepTime", "DepDelay", "DepDel15"]
    print("\n=== 5 premiers vols ===")
    df.select(cols).show(5, truncate=False)

    # 2. Aller-retour Delta Lake
    if DELTA_TEST_DIR.exists():
        shutil.rmtree(DELTA_TEST_DIR)
    df.select(cols).limit(1000).write.format("delta").mode("overwrite").save(str(DELTA_TEST_DIR))
    n_delta = spark.read.format("delta").load(str(DELTA_TEST_DIR)).count()
    print(f"Delta Lake OK : {n_delta} lignes écrites puis relues depuis {DELTA_TEST_DIR.name}/")

    spark.stop()
    shutil.rmtree(DELTA_TEST_DIR, ignore_errors=True)
    print("\nÉtape C validée : Spark lit le Parquet Bronze et écrit/relit du Delta Lake.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
