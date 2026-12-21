#!/usr/bin/env bash
# Exécuté une seule fois, à la création du volume Postgres (docker-entrypoint-initdb.d).
# Base « superset » : métadonnées de Superset (créée par POSTGRES_DB).
# Base « gold » : tables du dashboard, copiées depuis le lakehouse par export_gold_to_postgres.py.
#   - gold_ecriture : propriétaire, utilisé uniquement par le job d'export ;
#   - gold_lecture  : lecture seule, utilisé par Superset (principe du moindre privilège).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE gold_ecriture LOGIN PASSWORD '${GOLD_ECRITURE_PASSWORD}';
CREATE ROLE gold_lecture LOGIN PASSWORD '${GOLD_LECTURE_PASSWORD}';
CREATE DATABASE gold OWNER gold_ecriture;
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname gold <<SQL
REVOKE ALL ON DATABASE gold FROM PUBLIC;
GRANT CONNECT ON DATABASE gold TO gold_lecture;
GRANT USAGE ON SCHEMA public TO gold_lecture;
-- Les tables recréées par l'export seront automatiquement lisibles par Superset
ALTER DEFAULT PRIVILEGES FOR ROLE gold_ecriture IN SCHEMA public GRANT SELECT ON TABLES TO gold_lecture;
SQL
