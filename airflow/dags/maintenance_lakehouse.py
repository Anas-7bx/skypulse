"""
DAG quotidien de maintenance du lakehouse, chaque jour à 02:30 (UTC), avant pipeline_vols_daily.

Compacte (OPTIMIZE) les petits fichiers des tables Delta alimentées en continu (bronze/opensky,
silver/opensky_states, gold/eta_predictions, gold/eta_evaluation) pour les jours terminés, puis
efface les fichiers retirés depuis plus de 7 jours (VACUUM). Voir scripts/maintenance_lakehouse.py.

Tourne toujours sur ce PC : ces tables sont dans MinIO (le flux temps réel est local).
"""
from datetime import datetime, timedelta

from airflow.sdk import DAG, task
from skypulse_commun import lancer_script

with DAG(
    dag_id="maintenance_lakehouse",
    description="Compactage (OPTIMIZE) et nettoyage (VACUUM) des tables Delta du flux temps réel",
    schedule="30 2 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5), "execution_timeout": timedelta(hours=1)},
    tags=["skypulse", "maintenance"],
    doc_md=__doc__,
) as dag:

    @task
    def compacter_et_nettoyer():
        lancer_script("scripts/maintenance_lakehouse.py", "--vacuum", toujours_local=True)

    compacter_et_nettoyer()
