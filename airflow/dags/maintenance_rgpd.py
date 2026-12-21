"""
Étape V — DAG hebdomadaire de conservation des données (RGPD), le dimanche à 05:00 (UTC).

Supprime les données OpenSky plus anciennes que leur durée de conservation (Bronze 90 jours,
Silver 365 jours), puis efface physiquement les fichiers Delta retirés depuis plus de 7 jours
(VACUUM). Détail des règles : docs/rgpd.md.

Tourne toujours sur ce PC : les tables OpenSky sont dans MinIO (le flux temps réel est local).
"""
from datetime import datetime, timedelta

from airflow.sdk import DAG, task
from skypulse_commun import lancer_script

with DAG(
    dag_id="maintenance_rgpd",
    description="Durées de conservation des données OpenSky (Bronze 90 j, Silver 365 j) + VACUUM",
    schedule="0 5 * * 0",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5), "execution_timeout": timedelta(hours=1)},
    tags=["skypulse", "rgpd"],
    doc_md=__doc__,
) as dag:

    @task
    def purger_donnees_anciennes():
        lancer_script("scripts/rgpd.py", "purger", "--vacuum", toujours_local=True)

    purger_donnees_anciennes()
