"""
Vérifie que Spark lit le Bronze dans MinIO et y écrit / relit une table Delta.

Usage : python scripts/test_minio.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark_jobs"))
from common import LAKE, build_spark, lake_path  # noqa: E402


def main() -> int:
    if not LAKE.startswith("s3a://"):
        print(f"ERREUR : LAKE_PATH={LAKE}. Mets LAKE_PATH=s3a://lakehouse dans .env")
        return 1

    spark = build_spark("test_minio")
    spark.sparkContext.setLogLevel("ERROR")

    bronze = spark.read.parquet(lake_path("bronze", "bts"))
    print(f"\nBronze lu : {bronze.count():,} vols, {len(bronze.columns)} colonnes")

    test_dir = lake_path("_test_delta")
    bronze.select("FlightDate", "Origin", "Dest", "DepDelay").limit(1000) \
        .write.format("delta").mode("overwrite").save(test_dir)
    n = spark.read.format("delta").load(test_dir).count()
    print(f"Delta Lake : {n} lignes écrites puis relues")

    # Suppression de la table de test
    path = spark._jvm.org.apache.hadoop.fs.Path(test_dir)
    path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(path, True)
    spark.stop()

    ok = n == 1000
    print("MinIO validé" if ok else "ERREUR : nombre de lignes inattendu")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
