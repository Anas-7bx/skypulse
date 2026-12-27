"""
Configuration commune aux jobs Spark : emplacement du lakehouse et SparkSession.

Le stockage est choisi par LAKE_PATH dans .env :
  s3a://lakehouse  -> MinIO
  data             -> dossier local du projet
"""
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

# Utiliser le PySpark du venv et non une installation Spark système (SPARK_HOME).
os.environ.pop("SPARK_HOME", None)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from delta import configure_spark_with_delta_pip  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

# Doit être égale à la version de Hadoop embarquée par PySpark 3.5.3.
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.3.4"

LAKE = os.getenv("LAKE_PATH", "data").rstrip("/")


def lake_path(*parts: str) -> str:
    """lake_path("bronze", "bts") -> s3a://lakehouse/bronze/bts ou <projet>/data/bronze/bts"""
    base = LAKE if "://" in LAKE else (ROOT / LAKE).as_posix()
    return "/".join([base, *parts])


def build_spark(app_name: str, packages: list | None = None, configs: dict | None = None) -> SparkSession:
    """packages : dépendances Maven en plus de Delta (ex. le connecteur Kafka) ;
    configs : réglages Spark en plus (ex. métriques Prometheus du job de streaming)."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.ui.showConsoleProgress", "false")
        # Les heures BTS sont locales à chaque aéroport : en UTC, Spark les garde telles
        # quelles, sans les décaler selon le fuseau horaire du PC.
        .config("spark.sql.session.timeZone", "UTC")
        # Le JVM doit aussi être en UTC : sinon l'écriture JDBC (Postgres) décale les timestamps du
        # fuseau du PC (ex. Windows « Casablanca » = UTC+1 pour Java en hiver).
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
    )
    for cle, valeur in (configs or {}).items():
        builder = builder.config(cle, valeur)
    packages = list(packages or [])
    if LAKE.startswith("s3a://"):
        packages.append(HADOOP_AWS)
        endpoint = os.environ["MINIO_ENDPOINT"]
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https")).lower())
        )
    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()


def bornes_mois(mois: str) -> tuple:
    """"2024-12" -> (date(2024, 12, 1), date(2024, 12, 31)) : premier et dernier jour du mois."""
    import calendar
    from datetime import date
    annee, num = (int(x) for x in mois.split("-"))
    return date(annee, num, 1), date(annee, num, calendar.monthrange(annee, num)[1])
