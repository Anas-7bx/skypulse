#!/usr/bin/env bash
# Initialisation d'Airflow (conteneur airflow-init, lancé une fois en root) :
#   1. dossiers de logs et de cache Spark accessibles à l'utilisateur airflow (50000) ;
#   2. base de métadonnées créée ou mise à jour, utilisateur admin créé (via /entrypoint) ;
#   3. connexion SSH « bureau_ssh » vers le PC de calcul, visible dans Admin > Connections ;
#   4. compte « portail » en lecture seule (rôle Viewer) pour le portail web, si AIRFLOW_PORTAIL_PASSWORD est défini.
set -euo pipefail

mkdir -p /opt/airflow/logs /home/airflow/.ivy2
chown -R 50000:0 /opt/airflow/logs /home/airflow/.ivy2

/entrypoint airflow version

if [ -n "${BUREAU_SSH_HOST:-}" ]; then
  airflow connections delete bureau_ssh > /dev/null 2>&1 || true
  airflow connections add bureau_ssh \
    --conn-type ssh \
    --conn-host "$BUREAU_SSH_HOST" \
    --conn-login "$BUREAU_SSH_USER" \
    --conn-port 22 \
    --conn-description "PC de calcul (Tailscale) : tâches lourdes du DAG en mode bureau" \
    --conn-extra "{\"key_file\": \"/opt/airflow/secrets/bureau_ed25519\", \"host_key\": \"$BUREAU_SSH_HOST_KEY\", \"no_host_key_check\": \"false\", \"conn_timeout\": \"15\"}"
  echo "Connexion bureau_ssh enregistrée ($BUREAU_SSH_USER@$BUREAU_SSH_HOST)"
else
  echo "BUREAU_SSH_HOST absent de .env : pas de connexion bureau_ssh (mode local uniquement)"
fi

if [ -n "${AIRFLOW_PORTAIL_PASSWORD:-}" ]; then
  airflow users delete --username portail > /dev/null 2>&1 || true
  airflow users create --username portail --firstname Portail --lastname SkyPulse \
    --email portail@skypulse.local --role Viewer --password "$AIRFLOW_PORTAIL_PASSWORD" > /dev/null
  echo "Compte portail (Viewer) créé"
else
  echo "AIRFLOW_PORTAIL_PASSWORD absent de .env : pas de compte portail (page Plateforme sans les DAG)"
fi
