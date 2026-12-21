"""
DAG de test de l'étape O : vérifie qu'Airflow peut lancer les jobs SkyPulse.

À déclencher à la main (pas de planification). Les jobs tournent dans l'environnement Python
séparé de l'image ($JOBS_PYTHON), depuis le dossier du projet monté dans /opt/skypulse.
"""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="verifier_environnement",
    description="Vérifie Java, Spark, Delta et l'accès à MinIO depuis Airflow",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["skypulse", "test"],
) as dag:
    versions = BashOperator(
        task_id="versions",
        bash_command="java -version && $JOBS_PYTHON -c 'import pyspark, delta, mlflow, xgboost; "
                     "print(\"pyspark\", pyspark.__version__, \"| mlflow\", mlflow.__version__, "
                     "\"| xgboost\", xgboost.__version__)'",
    )
    spark_minio = BashOperator(
        task_id="spark_delta_minio",
        bash_command="cd $SKYPULSE_HOME && $JOBS_PYTHON scripts/verifier_environnement.py",
    )
    versions >> spark_minio
