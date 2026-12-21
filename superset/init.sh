#!/usr/bin/env bash
# Initialisation de Superset (conteneur superset-init, une fois) : tables de métadonnées,
# utilisateur admin, rôles par défaut, puis connexion « SkyPulse Gold » en lecture seule.
set -euo pipefail

superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname SkyPulse \
  --email admin@skypulse.local --password "$SUPERSET_ADMIN_PASSWORD" || true
superset init
superset set-database-uri --database_name "SkyPulse Gold" \
  --uri "postgresql+psycopg2://gold_lecture:${GOLD_LECTURE_PASSWORD}@superset-db:5432/gold"
echo "Superset prêt : http://localhost:8089 (utilisateur admin)"
