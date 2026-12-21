"""
Étape G — Spark Structured Streaming : topic Kafka opensky-states vers Delta Bronze et Silver.

Toutes les 30 secondes, Spark lit les nouveaux messages de Kafka et écrit :
  - bronze/opensky : le message JSON brut, tel que reçu, avec sa position dans Kafka
    (partition, offset) : on peut toujours tout recalculer à partir de là ;
  - silver/opensky_states : les mêmes données typées et nettoyées (positions absentes retirées,
    horodatages en timestamp, compagnie déduite de l'indicatif : « AAL123 » -> AA, vol 123) ;
    avions privés pseudonymisés (RGPD, voir docs/rgpd.md).

Le checkpoint retient les offsets Kafka déjà traités : après un arrêt, le job reprend là où il
s'était arrêté. Chaque lot est écrit avec son numéro (txnAppId / txnVersion) : si un lot est
rejoué après une panne, Delta l'ignore, donc pas de doublon.

Usage :
  python spark_jobs/bronze_to_silver_opensky.py            # en continu, un lot toutes les 30 s
  python spark_jobs/bronze_to_silver_opensky.py --une-fois  # traite ce qui attend, puis s'arrête

Supervision (étape S), lue par Prometheus :
  - http://127.0.0.1:8002/metrics : offsets Kafka traités par partition (le lag = dernier offset du
    topic, donné par kafka-exporter, moins l'offset traité), latence, taille et durée des lots
    (port : STREAMING_METRICS_PORT, 0 pour désactiver) ;
  - http://127.0.0.1:4040/metrics/prometheus : métriques natives du driver Spark.
"""
import argparse
import logging
import os
import sys
import time

from common import build_spark, lake_path
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from py4j.protocol import Py4JError
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"  # même version que PySpark
TOPIC = "opensky-states"
DECLENCHEUR = "30 seconds"
APP_ID = "bronze_to_silver_opensky"

# Message envoyé par scripts/ingest_opensky.py
SCHEMA_MESSAGE = StructType([StructField(n, t) for n, t in (
    ("icao24", StringType()), ("callsign", StringType()), ("origin_country", StringType()),
    ("time_position", LongType()), ("last_contact", LongType()), ("longitude", DoubleType()),
    ("latitude", DoubleType()), ("baro_altitude", DoubleType()), ("on_ground", BooleanType()),
    ("velocity", DoubleType()), ("true_track", DoubleType()), ("vertical_rate", DoubleType()),
    ("geo_altitude", DoubleType()), ("squawk", StringType()), ("spi", BooleanType()),
    ("position_source", IntegerType()), ("category", IntegerType()),
    ("snapshot_time", LongType()), ("ingested_at", LongType()),
)])

# Code OACI (3 lettres, utilisé dans l'indicatif radio) -> code IATA des 15 compagnies BTS
OACI_VERS_IATA = {
    "EDV": "9E", "AAL": "AA", "ASA": "AS", "JBU": "B6", "DAL": "DL", "FFT": "F9", "AAY": "G4", "HAL": "HA",
    "ENY": "MQ", "NKS": "NK", "JIA": "OH", "SKW": "OO", "UAL": "UA", "SWA": "WN", "RPA": "YX",
}

log = logging.getLogger("bronze_to_silver_opensky")

SEL = os.getenv("OPENSKY_PSEUDO_SEL", "")

# Métriques Prometheus (étape S)
OFFSET_TRAITE = Gauge("streaming_offset_traite", "Prochain offset Kafka à lire, par partition (déjà écrit en Delta)",
                      ["topic", "partition"])
MESSAGES = Counter("streaming_messages_traites", "Messages Kafka écrits dans Bronze et Silver")
LATENCE = Gauge("streaming_latence_secondes",
                "Délai entre l'arrivée dans Kafka du plus ancien message du dernier lot et son écriture en Silver")
DERNIER_LOT = Gauge("streaming_dernier_lot_timestamp", "Heure (Unix) de fin du dernier lot écrit")
DUREE_LOT = Histogram("streaming_duree_lot_secondes", "Durée d'écriture d'un lot (Bronze + Silver)",
                      buckets=(1, 2, 5, 10, 20, 30, 60, 120))

# Métriques natives du driver (exécuteurs, mémoire, débit du streaming) au format Prometheus
METRIQUES_SPARK = {
    "spark.ui.prometheus.enabled": "true",
    "spark.sql.streaming.metricsEnabled": "true",
    "spark.metrics.conf.*.sink.prometheusServlet.class": "org.apache.spark.metrics.sink.PrometheusServlet",
    "spark.metrics.conf.*.sink.prometheusServlet.path": "/metrics/prometheus",
}


def pseudonyme(colonne):
    """Empreinte SHA-256 salée (16 caractères, préfixe « h: ») : même avion -> même pseudonyme,
    mais impossible de retrouver l'immatriculation sans le sel (OPENSKY_PSEUDO_SEL dans .env)."""
    return F.concat(F.lit("h:"), F.substring(F.sha2(F.concat(F.lit(SEL), colonne), 256), 1, 16))


def vers_silver(bronze: DataFrame) -> DataFrame:
    m = F.from_json("value", SCHEMA_MESSAGE).alias("m")
    oaci = F.regexp_extract("callsign", r"^([A-Z]{3})\d", 1)
    table_iata = F.create_map(*[F.lit(x) for kv in OACI_VERS_IATA.items() for x in kv])
    # RGPD : un avion sans compagnie (indicatif = immatriculation, ex. N23675) est souvent un avion
    # privé, rattachable à son propriétaire : indicatif et icao24 pseudonymisés dès Silver.
    # Les vols de compagnies (AAL123...) sont des informations publiques et restent en clair.
    prive = F.col("airline_icao").isNull()
    return (
        bronze.select(m, "kafka_partition", "kafka_offset").select("m.*", "kafka_partition", "kafka_offset")
        .where(F.col("icao24").isNotNull() & F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
        .withColumn("airline_icao", F.when(oaci != "", oaci))
        .withColumn("pseudonymise", prive)
        .withColumn("callsign", F.when(prive & F.col("callsign").isNotNull(), pseudonyme(F.col("callsign")))
                    .otherwise(F.col("callsign")))
        .withColumn("icao24", F.when(prive, pseudonyme(F.col("icao24"))).otherwise(F.col("icao24")))
        .withColumn("Reporting_Airline", table_iata[F.col("airline_icao")])
        .withColumn("flight_number", F.regexp_extract("callsign", r"^[A-Z]{3}(\d+)", 1).cast("int"))
        .withColumn("position_time", F.timestamp_seconds("time_position"))
        .withColumn("last_contact", F.timestamp_seconds("last_contact"))
        .withColumn("snapshot_time", F.timestamp_seconds("snapshot_time"))
        .withColumn("ingested_at", F.timestamp_seconds("ingested_at"))
        .withColumn("snapshot_date", F.to_date("snapshot_time"))
        .withColumnRenamed("baro_altitude", "baro_altitude_m").withColumnRenamed("geo_altitude", "geo_altitude_m")
        .withColumnRenamed("velocity", "velocity_ms").withColumnRenamed("vertical_rate", "vertical_rate_ms")
        .drop("time_position")
        # Un même avion n'apparaît qu'une fois par instantané OpenSky
        .dropDuplicates(["icao24", "snapshot_time"])
    )


def ecrire_lot(lot: DataFrame, numero: int) -> None:
    """Écrit un micro-lot dans Bronze puis Silver ; un lot rejoué (même numéro) est ignoré par Delta."""
    debut = time.time()
    lot = lot.persist()
    par_partition = lot.groupBy("kafka_partition").agg(
        F.count(F.lit(1)).alias("n"), F.max("kafka_offset").alias("dernier"),
        F.min("kafka_timestamp").alias("plus_ancien")).collect()
    n = sum(p["n"] for p in par_partition)
    if n:
        for df, table in ((lot, ("bronze", "opensky")), (vers_silver(lot), ("silver", "opensky_states"))):
            (df.write.format("delta").mode("append").partitionBy(
                "ingest_date" if table[0] == "bronze" else "snapshot_date")
             .option("txnAppId", f"{APP_ID}_{table[1]}").option("txnVersion", numero)
             .option("mergeSchema", "true")   # colonne pseudonymise ajoutée à l'étape V
             .save(lake_path(*table)))
        fin = time.time()
        for p in par_partition:
            OFFSET_TRAITE.labels(TOPIC, str(p["kafka_partition"])).set(p["dernier"] + 1)
        LATENCE.set(fin - min(p["plus_ancien"] for p in par_partition).timestamp())
        MESSAGES.inc(n)
        DUREE_LOT.observe(fin - debut)
    DERNIER_LOT.set(time.time())
    lot.unpersist()
    log.info("Lot %d : %d messages", numero, n)


def main() -> int:
    parser = argparse.ArgumentParser(description="Kafka OpenSky vers Delta Bronze et Silver")
    parser.add_argument("--une-fois", action="store_true", help="traite les messages en attente puis s'arrête")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    for nom in ("py4j", "py4j.clientserver", "py4j.java_gateway"):
        logging.getLogger(nom).setLevel(logging.CRITICAL)

    port = int(os.getenv("STREAMING_METRICS_PORT", "8002"))
    if port and not args.une_fois:
        start_http_server(port, addr=os.getenv("METRICS_ADDR", "127.0.0.1"))
        log.info("Métriques Prometheus : http://127.0.0.1:%d/metrics", port)

    if not SEL:
        log.error("OPENSKY_PSEUDO_SEL manquant dans .env : sans sel, les pseudonymes seraient réversibles")
        return 1
    spark = build_spark(APP_ID, packages=[KAFKA], configs=METRIQUES_SPARK)
    spark.sparkContext.setLogLevel("ERROR")
    flux = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9094"))
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")       # premier lancement : tout l'historique du topic
        .option("maxOffsetsPerTrigger", 200_000)     # limite la taille d'un lot après une longue pause
        .option("failOnDataLoss", "false")           # messages expirés (plus de 7 jours) : on continue
        .load()
        .select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_timestamp"),
                F.current_timestamp().alias("ingest_time"), F.current_date().alias("ingest_date"))
    )
    ecriture = (flux.writeStream.foreachBatch(ecrire_lot)
                .option("checkpointLocation", lake_path("_checkpoints", APP_ID)))
    ecriture = ecriture.trigger(availableNow=True) if args.une_fois else ecriture.trigger(processingTime=DECLENCHEUR)
    requete = ecriture.start()
    log.info("Streaming démarré : %s -> bronze/opensky et silver/opensky_states (%s)", TOPIC,
             "une fois" if args.une_fois else f"toutes les {DECLENCHEUR}")
    try:
        requete.awaitTermination()
    except (KeyboardInterrupt, Py4JError, ConnectionError):
        # Sous Windows, Ctrl+C arrête aussi Java : Spark est souvent déjà fermé ici.
        # Aucun risque pour les données : au redémarrage, le checkpoint reprend au dernier lot
        # terminé, et un lot interrompu est refait sans doublon (txnVersion).
        log.info("Arrêt demandé (Ctrl+C) : reprise au prochain lancement grâce au checkpoint")
        for arreter in (requete.stop, spark.stop):
            try:
                arreter()
            except (Py4JError, ConnectionError):
                pass
        return 0
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
