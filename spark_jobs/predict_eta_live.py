"""
Prototype ETA : prédiction en continu de l'heure d'atterrissage des avions en approche.

Toutes les --intervalle secondes : lit le dernier relevé OpenSky de silver/opensky_states, garde les avions
en approche (eta_commun.py), devine leur destination, prédit les minutes restantes avec models/eta_arrivee/,
puis :
  - remplace la table Postgres gold.eta_live (lue par le portail, page « Arrivées ») ;
  - ajoute les prédictions à la table Delta gold/eta_predictions ;
  - tient à jour Postgres trajectoires (positions des avions de compagnies sur les --heures-trajet dernières heures),
    lue par la page « Suivi » du portail ;
  - toutes les --evaluer-toutes minutes, compare les prédictions passées aux atterrissages observés (evaluer_eta.py).
Un relevé déjà traité n'est pas recalculé. Métriques Prometheus sur le port 8003 (METRICS_PORT_ETA).

Usage :
  python spark_jobs/predict_eta_live.py              # en continu, toutes les 60 s
  python spark_jobs/predict_eta_live.py --une-fois   # un seul passage (test)
"""
import argparse
import json
import logging
import os
import sys
import time

import pandas as pd
import xgboost as xgb
from prometheus_client import Gauge, start_http_server
from pyspark.sql import functions as F

from common import ROOT, build_spark, lake_path
from eta_commun import FEATURES, aeroports, features_approche, positions_compagnies
from evaluer_eta import evaluer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("predict_eta_live")
POSTGRES_JDBC = "org.postgresql:postgresql:42.7.8"
DOSSIER = ROOT / "models" / "eta_arrivee"

M_RELEVE = Gauge("eta_dernier_releve_timestamp", "Heure (epoch) du dernier relevé OpenSky traité")
M_AVIONS = Gauge("eta_avions_en_approche", "Avions en approche dans le dernier relevé")
M_EVAL = Gauge("eta_derniere_evaluation_timestamp", "Heure (epoch) de la dernière évaluation en conditions réelles")
M_MAE = Gauge("eta_mae_reelle_minutes", "Erreur moyenne mesurée sur les atterrissages observés (48 h)", ["methode"])
M_DEST = Gauge("eta_destination_juste_ratio", "Part des prédictions suivies d'un atterrissage à l'aéroport deviné (48 h)")


class Trajectoires:
    """Table Postgres trajectoires : un ajout par relevé, purge au-delà de `heures` (remplissage complet au démarrage)."""

    def __init__(self, spark, jdbc: dict, heures: int):
        self.spark, self.jdbc, self.heures, self.pret = spark, jdbc, heures, False

    @staticmethod
    def colonnes(df):
        return df.select(
            "snapshot_time", "icao24", F.trim("callsign").alias("callsign"), F.col("Reporting_Airline").alias("compagnie"),
            F.round("latitude", 4).alias("lat"), F.round("longitude", 4).alias("lon"),
            F.round(F.coalesce("baro_altitude_m", "geo_altitude_m")).cast("int").alias("altitude_m"),
            F.round(F.col("velocity_ms") * 3.6).cast("int").alias("vitesse_kmh"),
            F.round("true_track").cast("int").alias("cap"), F.round("vertical_rate_ms", 1).alias("vitesse_verticale_ms"),
            F.col("on_ground").alias("au_sol")).where("lat IS NOT NULL AND lon IS NOT NULL")

    def sql(self, *requetes: str, transaction: bool = False) -> None:
        """Exécute les requêtes ; avec transaction=True, toutes ou aucune (un lecteur ne voit jamais d'état intermédiaire)."""
        jvm = self.spark.sparkContext._jvm
        conn = jvm.java.sql.DriverManager.getConnection(self.jdbc["url"], self.jdbc["user"], self.jdbc["password"])
        try:
            conn.setAutoCommit(not transaction)
            st = conn.createStatement()
            for r in requetes:
                st.execute(r)
            if transaction:
                conn.commit()
        except Exception:
            if transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def mettre_a_jour(self, pos, releve, dernier) -> None:
        t0 = time.time()
        if not self.pret:   # démarrage : on remplit avec l'historique récent
            historique = pos.where(F.col("snapshot_time") >= F.lit(dernier) - F.expr(f"INTERVAL {self.heures} HOURS"))
            (self.colonnes(historique).write.format("jdbc").options(**self.jdbc, dbtable="public.trajectoires")
                .option("truncate", "true").option("batchsize", 20000).mode("overwrite").save())
            self.sql("CREATE INDEX IF NOT EXISTS trajectoires_icao24 ON trajectoires (icao24, snapshot_time)",
                     "CREATE INDEX IF NOT EXISTS trajectoires_temps ON trajectoires (snapshot_time)")
            self.pret = True
        else:
            (self.colonnes(releve).write.format("jdbc").options(**self.jdbc, dbtable="public.trajectoires")
                .mode("append").save())
            self.sql(f"DELETE FROM trajectoires WHERE snapshot_time < TIMESTAMP '{dernier}' - INTERVAL '{self.heures} hours'")
        log.info("Trajectoires mises à jour (%.1f s)", time.time() - t0)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--intervalle", type=int, default=60)
    parser.add_argument("--une-fois", action="store_true")
    parser.add_argument("--heures-trajet", type=int, default=3, help="historique des positions gardé pour le suivi")
    parser.add_argument("--evaluer-toutes", type=int, default=10, help="minutes entre deux évaluations (0 = jamais)")
    args = parser.parse_args()
    if not (DOSSIER / "modele.json").exists():
        log.error("Modèle absent : lancer d'abord python spark_jobs/train_eta.py")
        return 1
    mot_de_passe = os.getenv("GOLD_ECRITURE_PASSWORD")
    if not mot_de_passe:
        log.error("GOLD_ECRITURE_PASSWORD manquant dans .env")
        return 1
    jdbc = {"url": os.getenv("GOLD_JDBC_URL", "jdbc:postgresql://127.0.0.1:5433/gold"),
            "user": os.getenv("GOLD_ECRITURE_USER", "gold_ecriture"), "password": mot_de_passe,
            "driver": "org.postgresql.Driver"}

    modele = xgb.Booster()
    modele.load_model(DOSSIER / "modele.json")
    infos = json.loads((DOSSIER / "infos.json").read_text(encoding="utf-8"))
    categories = infos["categories"]["aeroport"]

    os.environ["SPARK_DRIVER_MEMORY"] = os.getenv("ETA_DRIVER_MEMORY", "2g")
    spark = build_spark("predict_eta_live", packages=[POSTGRES_JDBC])
    spark.sparkContext.setLogLevel("ERROR")
    aeros = aeroports(spark).cache()
    suivi = Trajectoires(spark, jdbc, args.heures_trajet)
    dernier_traite = None
    derniere_eval = 0.0
    if not args.une_fois:
        start_http_server(int(os.getenv("METRICS_PORT_ETA", "8003")), addr=os.getenv("METRICS_ADDR", "127.0.0.1"))
    log.info("Prédiction ETA en continu (modèle entraîné le %s sur %s atterrissages), toutes les %d s",
             infos["entraine_le"], infos["donnees"]["atterrissages"], args.intervalle)
    try:
        while True:
            debut = time.time()
            pos = positions_compagnies(spark).where(F.col("snapshot_date") >= F.date_sub(F.current_date(), 1))
            dernier = pos.agg(F.max("snapshot_time")).first()[0]
            if dernier is None:
                log.warning("Aucun relevé OpenSky récent dans silver/opensky_states")
            elif dernier == dernier_traite:
                log.info("Relevé %s déjà traité, en attente du suivant", dernier)
            else:
                releve = pos.where(F.col("snapshot_time") == F.lit(dernier))
                try:
                    suivi.mettre_a_jour(pos, releve, dernier)
                except Exception as exc:  # le suivi ne doit jamais arrêter la prédiction
                    log.error("Trajectoires en échec : %s", str(exc).splitlines()[0])
                feats = features_approche(releve, aeros).toPandas()
                n_avions = releve.select("icao24").distinct().count()
                if feats.empty:
                    log.info("Relevé %s : aucun avion en approche", dernier)
                else:
                    x = feats[FEATURES].copy()
                    # Un aéroport absent de l'entraînement devient « inconnu » (NaN) : XGBoost le gère
                    x["aeroport"] = pd.Categorical(x["aeroport"], categories=categories)
                    feats["eta_min"] = modele.predict(xgb.DMatrix(x, enable_categorical=True)).clip(min=0)
                    feats["heure_atterrissage_prevue"] = feats["snapshot_time"] + pd.to_timedelta(feats["eta_min"], unit="m")
                    feats["predit_a"] = pd.Timestamp.now(tz="UTC").tz_localize(None)
                    sortie = feats[["snapshot_time", "icao24", "callsign", "Reporting_Airline", "aeroport", "dist_km",
                                    "ecart_cap", "altitude_m", "vitesse_kmh", "vitesse_verticale_ms", "eta_naif_min",
                                    "eta_min", "heure_atterrissage_prevue", "predit_a"]].rename(
                        columns={"Reporting_Airline": "compagnie"})
                    sdf = spark.createDataFrame(sortie)
                    # Écriture dans une table de transit, puis remplacement du contenu de eta_live en une seule
                    # transaction : écrire directement (TRUNCATE puis INSERT) laissait la table vide quelques
                    # secondes, et le portail affichait alors « 0 avion en approche ».
                    (sdf.write.format("jdbc").options(**jdbc, dbtable="public.eta_live_transit").option("truncate", "true")
                        .mode("overwrite").save())
                    suivi.sql("CREATE TABLE IF NOT EXISTS eta_live (LIKE eta_live_transit)")
                    suivi.sql("DELETE FROM eta_live", "INSERT INTO eta_live SELECT * FROM eta_live_transit", transaction=True)
                    (sdf.withColumn("prediction_date", F.to_date("snapshot_time")).write.format("delta").mode("append")
                        .partitionBy("prediction_date").save(lake_path("gold", "eta_predictions")))
                    M_AVIONS.set(len(sortie))
                    log.info("Relevé %s : %d avions, %d en approche vers %d aéroports, ETA médian %.1f min (%.1f s)",
                             dernier, n_avions, len(sortie), sortie["aeroport"].nunique(), sortie["eta_min"].median(),
                             time.time() - debut)
                dernier_traite = dernier
                M_RELEVE.set(pd.Timestamp(dernier).tz_localize("UTC").timestamp())
            if args.evaluer_toutes and time.time() - derniere_eval >= args.evaluer_toutes * 60:
                try:
                    bilan = evaluer(spark, 48, aeros)
                    if bilan:
                        if bilan["mae_min"] is not None:
                            M_MAE.labels("modele").set(bilan["mae_min"])
                            M_MAE.labels("distance_vitesse").set(bilan["mae_naif_min"])
                        if bilan["observees"]:
                            M_DEST.set(bilan["destination_juste"] / bilan["observees"])
                    M_EVAL.set(time.time())
                except Exception as exc:  # l'évaluation ne doit jamais arrêter la prédiction
                    log.error("Évaluation en échec : %s", str(exc).splitlines()[0])
                derniere_eval = time.time()
            if args.une_fois:
                return 0
            time.sleep(max(5, args.intervalle - (time.time() - debut)))
    except KeyboardInterrupt:
        log.info("Arrêt demandé")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
