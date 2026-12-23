"""
Prototype « ETA temps réel » : outils communs à l'entraînement (train_eta.py) et à la prédiction (predict_eta_live.py).

Logique :
  1. Approche : un avion de compagnie en vol, en descente (vitesse verticale < -1,5 m/s) et sous 6 000 m.
  2. Destination devinée : l'aéroport le plus proche situé dans l'axe de l'avion (écart de cap <= 30°, distance <= 300 km),
     parmi les aéroports US de la table Gold kpi_airport_monthly.
  3. Features : distance et écart de cap vers cette destination, altitude, vitesses, ETA « naïf » (distance / vitesse sol),
     heure UTC, aéroport.
  4. Réponse (entraînement seulement) : l'atterrissage réellement observé dans OpenSky, c'est-à-dire le premier relevé
     « au sol » à moins de 10 km d'un aéroport après un relevé en vol.

Prototype : la logique est complète, mais quelques heures de flux ne suffisent pas pour une précision fiable.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import lake_path

RAYON_TERRE_KM = 6371.0
ALTITUDE_MAX_M = 6000.0
DESCENTE_MIN_MS = -1.5
DISTANCE_MAX_KM = 300.0
ECART_CAP_MAX = 30.0
RAYON_ATTERRISSAGE_KM = 10.0

NUMERIQUES = ["dist_km", "ecart_cap", "altitude_m", "vitesse_kmh", "vitesse_verticale_ms", "eta_naif_min", "heure_utc"]
CATEGORIELLES = ["aeroport"]
FEATURES = NUMERIQUES + CATEGORIELLES


def aeroports(spark: SparkSession) -> DataFrame:
    """Code et coordonnées des aéroports US connus du projet (355), table Gold du dashboard."""
    return (spark.read.format("delta").load(lake_path("gold", "kpi_airport_monthly"))
            .where("latitude IS NOT NULL AND longitude IS NOT NULL")
            .groupBy(F.col("Origin").alias("aeroport"))
            .agg(F.first("latitude").alias("a_lat"), F.first("longitude").alias("a_lon")))


def distance_km(lat1, lon1, lat2, lon2):
    """Distance du grand cercle (haversine), en colonnes Spark."""
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi, dlam = p2 - p1, F.radians(lon2) - F.radians(lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dlam / 2) ** 2
    return 2 * RAYON_TERRE_KM * F.asin(F.sqrt(a))


def cap_deg(lat1, lon1, lat2, lon2):
    """Cap initial du point 1 vers le point 2, en degrés (0 = nord, sens horaire)."""
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dlam = F.radians(lon2) - F.radians(lon1)
    x = F.sin(dlam) * F.cos(p2)
    y = F.cos(p1) * F.sin(p2) - F.sin(p1) * F.cos(p2) * F.cos(dlam)
    return (F.degrees(F.atan2(x, y)) + 360) % 360


def positions_compagnies(spark: SparkSession) -> DataFrame:
    """Relevés OpenSky Silver des vols de compagnies (les avions privés, pseudonymisés, sont exclus)."""
    return (spark.read.format("delta").load(lake_path("silver", "opensky_states"))
            .where("Reporting_Airline IS NOT NULL")
            .select("icao24", "callsign", "Reporting_Airline", "snapshot_time", "snapshot_date", "latitude", "longitude",
                    "baro_altitude_m", "geo_altitude_m", "velocity_ms", "true_track", "vertical_rate_ms", "on_ground"))


def en_approche(positions: DataFrame) -> DataFrame:
    return positions.where(
        (~F.col("on_ground")) & F.col("velocity_ms").isNotNull() & (F.col("velocity_ms") > 30)
        & F.col("true_track").isNotNull() & F.col("vertical_rate_ms").isNotNull()
        & (F.col("vertical_rate_ms") < DESCENTE_MIN_MS)
        & (F.coalesce("baro_altitude_m", "geo_altitude_m") < ALTITUDE_MAX_M))


def features_approche(positions: DataFrame, aeros: DataFrame) -> DataFrame:
    """Avions en approche avec leur destination devinée et les features du modèle (une ligne par avion et par relevé)."""
    app = en_approche(positions)
    paires = (app.crossJoin(F.broadcast(aeros))
              .withColumn("dist_km", distance_km("latitude", "longitude", "a_lat", "a_lon"))
              .where(F.col("dist_km") <= DISTANCE_MAX_KM)
              .withColumn("cap_aero", cap_deg("latitude", "longitude", "a_lat", "a_lon"))
              .withColumn("ecart_cap", F.abs(((F.col("true_track") - F.col("cap_aero") + 540) % 360) - 180))
              .where((F.col("ecart_cap") <= ECART_CAP_MAX) | (F.col("dist_km") <= 15)))
    # Destination devinée : l'aéroport aligné le plus proche
    rang = F.row_number().over(Window.partitionBy("icao24", "snapshot_time").orderBy("dist_km"))
    choix = paires.withColumn("r", rang).where("r = 1").drop("r", "cap_aero", "a_lat", "a_lon")
    vitesse_kmh = F.col("velocity_ms") * 3.6
    return (choix
            .withColumn("altitude_m", F.coalesce("baro_altitude_m", "geo_altitude_m"))
            .withColumn("vitesse_kmh", vitesse_kmh)
            .withColumn("vitesse_verticale_ms", F.col("vertical_rate_ms"))
            .withColumn("eta_naif_min", F.col("dist_km") / vitesse_kmh * 60)
            .withColumn("heure_utc", F.hour("snapshot_time")))


def atterrissages(positions: DataFrame, aeros: DataFrame) -> DataFrame:
    """Atterrissages observés : relevé au sol précédé d'un relevé en vol (au plus 5 min avant), près d'un aéroport.
    Instant d'atterrissage = milieu des deux relevés (OpenSky ne voit l'avion que toutes les 90 s)."""
    w = Window.partitionBy("icao24").orderBy("snapshot_time")
    t = (positions.select("icao24", "snapshot_time", "on_ground", "latitude", "longitude")
         .withColumn("sol_avant", F.lag("on_ground").over(w))
         .withColumn("t_avant", F.lag("snapshot_time").over(w)))
    poses = t.where((~F.col("sol_avant")) & F.col("on_ground")
                    & (F.col("snapshot_time").cast("long") - F.col("t_avant").cast("long") <= 300))
    poses = poses.withColumn("t_atterrissage", F.timestamp_seconds(
        (F.col("snapshot_time").cast("long") + F.col("t_avant").cast("long")) / 2))
    proches = (poses.crossJoin(F.broadcast(aeros))
               .withColumn("d", distance_km("latitude", "longitude", "a_lat", "a_lon"))
               .where(F.col("d") <= RAYON_ATTERRISSAGE_KM))
    rang = F.row_number().over(Window.partitionBy("icao24", "snapshot_time").orderBy("d"))
    return (proches.withColumn("r", rang).where("r = 1")
            .select("icao24", "t_atterrissage", F.col("snapshot_time").alias("t_sol"), F.col("aeroport").alias("aeroport_reel")))
