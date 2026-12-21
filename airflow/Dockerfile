# Image Airflow de SkyPulse : Airflow 3.4.1 + Java 17 + environnement Python des jobs Spark.
#
# Les jobs (PySpark, MLflow, XGBoost, Great Expectations) ont leurs propres versions de
# bibliothèques : ils sont installés dans un environnement séparé (/opt/venv-jobs) pour ne pas
# entrer en conflit avec celles d'Airflow.
FROM apache/airflow:3.4.1-python3.11

# Debian 13 (base de l'image) ne fournit plus Java 17, requis par Spark 3.5 :
# on copie le JRE 17 officiel d'Eclipse Temurin.
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}" \
    JOBS_PYTHON=/opt/venv-jobs/bin/python

USER root
RUN python -m venv /opt/venv-jobs && chown -R airflow:0 /opt/venv-jobs
USER airflow

COPY requirements-jobs.txt /tmp/requirements-jobs.txt
RUN /opt/venv-jobs/bin/pip install --no-cache-dir -r /tmp/requirements-jobs.txt

# La base MLflow (partagée avec Windows) contient des chemins comme file:///C:/Users/.../mlflow :
# un lien sous ce même chemin vers le dossier mlflow du projet monté dans /opt/skypulse.
ARG MLFLOW_DIR_HOTE=""
USER root
RUN if [ -n "$MLFLOW_DIR_HOTE" ]; then \
        mkdir -p "$(dirname "$MLFLOW_DIR_HOTE")" && ln -s /opt/skypulse/mlflow "$MLFLOW_DIR_HOTE"; \
    fi
USER airflow
