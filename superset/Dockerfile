# Image Superset de SkyPulse : Superset 6.1.0 + pilote PostgreSQL (absent de l'image officielle).
FROM apache/superset:6.1.0

USER root
RUN uv pip install --no-cache --python /app/.venv/bin/python psycopg2-binary==2.9.13
USER superset
