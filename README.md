# Projet BigData — Suivi vols temps réel et prédiction retards

Projet académique EMSI — Processus Décisionnel BigData.

## Objectif
Plateforme décisionnelle de bout en bout : ingestion batch (BTS) + stream (OpenSky),
lakehouse Delta Lake médaillon, ML Spark MLlib, orchestration Airflow,
restitution Superset + Grafana.

## Stack
Kafka · MinIO · Delta Lake · Spark · Great Expectations · Airflow · MLflow · Superset · Grafana

## Démarrage rapide
```bash
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
python scripts/ingest_bts.py
```
