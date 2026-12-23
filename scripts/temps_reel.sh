#!/usr/bin/env bash
# Lance et surveille les programmes du flux temps réel qui tournent sur le Mac (hors Docker) :
#   producteur OpenSky -> Kafka, streaming Spark Kafka -> Delta, prédiction ETA, interface MLflow.
# Chaque programme tourne dans une boucle qui le relance 30 s après un arrêt (crash, coupure réseau,
# erreur S3 au réveil du Mac...). caffeinate empêche la mise en veille tant que le flux tourne
# (sur secteur ; l'écran peut s'éteindre).
#
# Usage : scripts/temps_reel.sh demarrer | arreter | etat | journaux [nom]
#   PID dans run/, journaux dans logs/<nom>.log (et logs/<nom>.relances.log pour les relances).
# Démarrage automatique à l'ouverture de session : scripts/temps_reel.sh installer (agent launchd),
# retrait : scripts/temps_reel.sh desinstaller.
set -u
RACINE="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$RACINE/run"
LOGS="$RACINE/logs"
mkdir -p "$RUN" "$LOGS"

# nom|commande (lancée depuis la racine, venv activé, .env chargé)
PROGRAMMES=(
  "opensky_producer|python scripts/ingest_opensky.py"
  "opensky_streaming|python spark_jobs/bronze_to_silver_opensky.py"
  "eta_live|python spark_jobs/predict_eta_live.py"
  "mlflow_ui|mlflow ui --backend-store-uri sqlite:///mlflow/mlflow.db --host 127.0.0.1 --port 5001"
)
PLIST="$HOME/Library/LaunchAgents/com.skypulse.temps-reel.plist"

vivant() { [ -f "$RUN/$1.pid" ] && kill -0 "$(cat "$RUN/$1.pid")" 2>/dev/null; }

superviser() {   # boucle de relance d'un programme (tourne en arrière-plan)
  local nom="$1" commande="$2"
  cd "$RACINE" || exit 1
  # shellcheck disable=SC1091
  source venv/bin/activate
  set -a; . ./.env; set +a
  export SPARK_LOCAL_IP=127.0.0.1
  trap 'kill "$enfant" 2>/dev/null; wait "$enfant" 2>/dev/null; exit 0' TERM INT
  while true; do
    echo "$(date '+%F %T') démarrage" >> "$LOGS/$nom.relances.log"
    [ -f "$LOGS/$nom.log" ] && mv "$LOGS/$nom.log" "$LOGS/$nom.precedent.log"
    bash -c "exec $commande" > "$LOGS/$nom.log" 2>&1 &
    enfant=$!
    wait "$enfant"
    code=$?
    echo "$(date '+%F %T') arrêt (code $code), relance dans 30 s" >> "$LOGS/$nom.relances.log"
    sleep 30
  done
}

demarrer() {
  for ligne in "${PROGRAMMES[@]}"; do
    nom="${ligne%%|*}"; commande="${ligne#*|}"
    if vivant "$nom"; then echo "  $nom : déjà lancé (PID $(cat "$RUN/$nom.pid"))"; continue; fi
    if [ "$nom" = mlflow_ui ] && lsof -iTCP:5001 -sTCP:LISTEN >/dev/null 2>&1; then
      echo "  $nom : le port 5001 est déjà pris (MLflow lancé à la main ?) : ignoré"; continue
    fi
    nohup "$0" _superviser "$nom" "$commande" > /dev/null 2>&1 &
    echo $! > "$RUN/$nom.pid"
    echo "  $nom : lancé (PID $!), journal logs/$nom.log"
  done
  if ! vivant caffeinate; then
    nohup caffeinate -is > /dev/null 2>&1 &
    echo $! > "$RUN/caffeinate.pid"
    echo "  caffeinate : mise en veille bloquée tant que le flux tourne"
  fi
}

arreter() {
  for f in "$RUN"/*.pid; do
    [ -e "$f" ] || continue
    nom="$(basename "$f" .pid)"; pid="$(cat "$f")"
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid"; echo "  $nom : arrêté"
    fi
    rm -f "$f"
  done
}

etat() {
  for ligne in "${PROGRAMMES[@]}" "caffeinate|"; do
    nom="${ligne%%|*}"
    if vivant "$nom"; then
      relances=$(grep -c "arrêt" "$LOGS/$nom.relances.log" 2>/dev/null || true)
      printf "  %-18s en marche (PID %s)%s\n" "$nom" "$(cat "$RUN/$nom.pid")" \
        "$([ "${relances:-0}" -gt 0 ] && echo ", relancé $relances fois")"
    else
      printf "  %-18s arrêté\n" "$nom"
    fi
  done
}

installer() {
  mkdir -p "$(dirname "$PLIST")"
  cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>com.skypulse.temps-reel</string>
  <key>ProgramArguments</key><array><string>$RACINE/scripts/temps_reel.sh</string><string>demarrer</string></array>
  <key>RunAtLoad</key><true/>
  <key>StandardOutPath</key><string>$LOGS/temps_reel_launchd.log</string>
  <key>StandardErrorPath</key><string>$LOGS/temps_reel_launchd.log</string>
  <key>EnvironmentVariables</key><dict><key>PATH</key><string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string></dict>
</dict></plist>
EOF
  launchctl bootstrap "gui/$(id -u)" "$PLIST" 2>/dev/null || launchctl load "$PLIST"
  echo "Agent launchd installé : le flux temps réel démarrera à chaque ouverture de session ($PLIST)"
}

desinstaller() {
  launchctl bootout "gui/$(id -u)" "$PLIST" 2>/dev/null || launchctl unload "$PLIST" 2>/dev/null
  rm -f "$PLIST"
  echo "Agent launchd retiré (les programmes en cours ne sont pas arrêtés : scripts/temps_reel.sh arreter)"
}

case "${1:-etat}" in
  demarrer) demarrer ;;
  arreter) arreter ;;
  etat) etat ;;
  journaux) tail -n 30 -f "$LOGS/${2:-eta_live}.log" ;;
  installer) installer ;;
  desinstaller) desinstaller ;;
  _superviser) superviser "$2" "$3" ;;
  *) sed -n 2,12p "$0"; exit 1 ;;
esac
