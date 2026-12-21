"""
Étape P — DAG hebdomadaire : réentraîne le modèle retenu chaque dimanche à 04:00 (UTC).

    synchroniser_code -> verifier_mode -> entrainer_xgboost -> enregistrer_si_meilleur

Le modèle en service est XGBoost avec météo (étape M/J : meilleur que GBT sur la validation),
c'est donc lui qui est réentraîné, sur les 11,4 millions de vols d'entraînement, sur le GPU
du PC bureau. Le nouveau modèle ne remplace celui du registre MLflow (alias staging) que si
son AUC de validation est meilleure.

Ce DAG exige le mode bureau : l'entraînement complet est impossible dans le Docker local.
"""
from datetime import datetime, timedelta

from airflow.exceptions import AirflowSkipException
from airflow.sdk import DAG, task
from skypulse_commun import lancer_script, mode_execution, synchroniser_code

with DAG(
    dag_id="retrain_weekly",
    description="Réentraînement hebdomadaire de XGBoost (GPU du PC bureau) et promotion si meilleur",
    schedule="0 4 * * 0",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(hours=3)},
    tags=["skypulse", "ml"],
    doc_md=__doc__,
) as dag:

    @task
    def synchroniser():
        synchroniser_code()

    @task
    def verifier_mode():
        if mode_execution() != "bureau":
            raise AirflowSkipException("Mode local : réentraînement impossible sans le PC bureau, ignoré")

    @task
    def entrainer_xgboost():
        lancer_script("spark_jobs/train_model_xgboost.py", "--meteo", "--device", "cuda")

    @task
    def enregistrer_si_meilleur():
        lancer_script("spark_jobs/register_model.py", "--modele", "xgboost_meteo", "--si-meilleur")

    synchroniser() >> verifier_mode() >> entrainer_xgboost() >> enregistrer_si_meilleur()
