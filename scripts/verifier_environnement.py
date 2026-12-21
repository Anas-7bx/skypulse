"""
Vérifie qu'un environnement peut exécuter les jobs SkyPulse : Java, Spark, Delta et accès au lakehouse.

Écrit puis relit une petite table Delta dans _tests/environnement, puis compte les fichiers Bronze BTS.
Utilisé par le DAG Airflow verifier_environnement (étape O) ; fonctionne aussi en local.

Usage : python scripts/verifier_environnement.py
"""
import platform
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark_jobs"))
from common import LAKE, build_spark, lake_path  # noqa: E402


def main() -> int:
    java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    print(f"Python {platform.python_version()} | {java}")
    print(f"Lakehouse : {LAKE}")

    spark = build_spark("verifier_environnement")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        print(f"Spark {spark.version}")
        cible = lake_path("_tests", "environnement")
        spark.range(1000).withColumnRenamed("id", "n").write.format("delta").mode("overwrite").save(cible)
        n = spark.read.format("delta").load(cible).count()
        print(f"Écriture puis lecture Delta : {n} lignes")
        if n != 1000:
            raise RuntimeError("la table relue n'a pas le bon nombre de lignes")
        bts = spark.read.parquet(lake_path("bronze", "bts")).inputFiles()
        print(f"Bronze BTS : {len(bts)} fichiers lisibles")
    finally:
        spark.stop()
    print("Environnement prêt")
    return 0


if __name__ == "__main__":
    sys.exit(main())
