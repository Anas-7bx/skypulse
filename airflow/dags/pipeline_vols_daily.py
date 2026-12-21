"""
Étape P — DAG quotidien : toute la chaîne batch SkyPulse, chaque jour à 03:00 (UTC).

    synchroniser_code -> telecharger_bts -> bronze_to_silver_bts -> validate_silver_ge
        -> silver_to_gold_features -> join_weather -> predict_upcoming -> rapatrier_gold -> export_postgres
        -> silver_to_gold_kpi -----------------------------------------/

Chaque exécution traite un mois (paramètre « mois ») : les features d'un mois ne dépendent que
des 30 jours précédents, donc le résultat est identique à un recalcul complet. Les données BTS
s'arrêtent en décembre 2024 : par défaut, le DAG rejoue décembre 2024 et prédit les vols du
20/12/2024 à 14 h UTC (paramètre « maintenant »). Déclenchement manuel : bouton « Trigger » avec
d'autres valeurs.

Où tourne le calcul : variable Airflow mode_execution (bureau ou local), voir skypulse_commun.py.
Une seule tâche Spark à la fois (max_active_tasks=1) pour ne pas saturer la mémoire.
"""
import logging
from datetime import datetime, timedelta

from airflow.sdk import DAG, Param, get_current_context, task
from skypulse_commun import lancer_script, mode_execution, rapatrier_gold, synchroniser_code


def signaler_echec(context) -> None:
    ti = context["task_instance"]
    logging.getLogger("skypulse.alertes").error("ÉCHEC de %s.%s (essai %s) : voir le log de la tâche, le pipeline est arrêté",
                 ti.dag_id, ti.task_id, ti.try_number)


def params() -> dict:
    return get_current_context()["params"]


with DAG(
    dag_id="pipeline_vols_daily",
    description="Chaîne batch complète : BTS -> Silver -> contrôles -> features -> KPI -> prédictions",
    schedule="0 3 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    params={
        "mois": Param("2024-12", type="string", pattern=r"^20(23|24)-(0[1-9]|1[0-2])$",
                      description="Mois traité (AAAA-MM), entre 2023-01 et 2024-12"),
        "maintenant": Param("2024-12-20 14:00", type="string",
                            description="Heure UTC simulée des prédictions (vols de l'heure suivante)"),
    },
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "on_failure_callback": signaler_echec,
                  "execution_timeout": timedelta(hours=1)},
    tags=["skypulse", "batch"],
    doc_md=__doc__,
) as dag:

    @task
    def synchroniser():
        synchroniser_code()

    @task
    def telecharger_bts():
        lancer_script("scripts/ingest_bts.py", "--mois", params()["mois"])
        if mode_execution() == "local":   # en local, le lakehouse est MinIO : on y envoie le fichier
            lancer_script("scripts/upload_bronze_minio.py")

    @task
    def bronze_to_silver_bts():
        lancer_script("spark_jobs/bronze_to_silver_bts.py", "--mois", params()["mois"])

    @task
    def validate_silver_ge():
        lancer_script("scripts/validate_silver.py", "--mois", params()["mois"])

    @task
    def silver_to_gold_features():
        lancer_script("spark_jobs/silver_to_gold_features.py", "--mois", params()["mois"])

    @task
    def join_weather():
        lancer_script("spark_jobs/join_weather.py", "--mois", params()["mois"])

    @task
    def silver_to_gold_kpi():
        lancer_script("spark_jobs/silver_to_gold_kpi.py")

    @task
    def predict_upcoming():
        lancer_script("spark_jobs/predict_upcoming_flights.py", "--maintenant", params()["maintenant"])

    @task(trigger_rule="all_success")
    def rapatrier():
        rapatrier_gold()

    @task
    def export_postgres():
        # Superset ne lit pas Delta : copie des tables Gold (MinIO) dans le Postgres de Superset.
        # Toujours ici : MinIO et Postgres sont des conteneurs de ce PC.
        lancer_script("spark_jobs/export_gold_to_postgres.py", toujours_local=True)

    valide = synchroniser() >> telecharger_bts() >> bronze_to_silver_bts() >> validate_silver_ge()
    prediction = valide >> silver_to_gold_features() >> join_weather() >> predict_upcoming()
    kpi = valide >> silver_to_gold_kpi()
    [prediction, kpi] >> rapatrier() >> export_postgres()
