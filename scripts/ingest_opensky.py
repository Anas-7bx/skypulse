"""
Étape G — Producer Kafka : positions des avions en temps réel (OpenSky) vers le topic opensky-states.

À chaque tour, le script interroge /states/all sur une zone géographique et envoie chaque avion
comme un message JSON (clé = icao24, l'identifiant unique de l'avion : tous les messages d'un
même avion vont dans la même partition, donc restent dans l'ordre).

Quota OpenSky (compte gratuit) : 4 000 crédits par jour ; une zone de plus de 400 degrés carrés
(comme les États-Unis) coûte 4 crédits par appel, soit 1 000 appels par jour, un toutes les
~90 s. Pour une démo, --intervalle 10 est possible mais épuise le quota en ~3 h.
Quota épuisé : OpenSky répond 429 et indique l'attente ; le script attend puis reprend.

Authentification : OAuth2 « client credentials » avec OPENSKY_CLIENT_ID et OPENSKY_CLIENT_SECRET
lus dans .env (jamais affichés). Sans eux, mode anonyme : 400 crédits par jour seulement.

Usage :
  python scripts/ingest_opensky.py                      # États-Unis, toutes les 90 s, sans fin
  python scripts/ingest_opensky.py --intervalle 10      # démo
  python scripts/ingest_opensky.py --zone test --tours 1  # un seul appel sur une petite zone (1 crédit)

Supervision (étape S) : les métriques Prometheus du producer sont publiées sur
http://127.0.0.1:8001/metrics (port : OPENSKY_METRICS_PORT, 0 pour désactiver) ; Prometheus les
lit toutes les 10 s pour le dashboard Grafana « Pipeline Temps Réel ».
"""
import argparse
import json
import logging
import os
import signal
import sys
import time
from pathlib import Path

import requests
from confluent_kafka import Producer
from dotenv import load_dotenv
from prometheus_client import Counter, Gauge, Histogram, start_http_server

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

# Métriques Prometheus (étape S)
AVIONS = Gauge("opensky_avions_suivis", "Avions présents dans le dernier instantané OpenSky", ["etat"])
MESSAGES = Counter("opensky_messages_envoyes", "Messages envoyés dans le topic Kafka")
APPELS = Counter("opensky_appels", "Appels réussis à l'API OpenSky")
ERREURS = Counter("opensky_erreurs_api", "Appels OpenSky en erreur", ["type"])
CREDITS = Gauge("opensky_credits_restants", "Crédits OpenSky restants aujourd'hui")
DERNIER = Gauge("opensky_dernier_message_timestamp", "Heure (Unix) du dernier envoi vers Kafka")
INSTANT = Gauge("opensky_instantane_timestamp", "Heure (Unix) de l'instantané OpenSky envoyé en dernier")
DUREE = Histogram("opensky_appel_duree_secondes", "Durée d'un appel à l'API OpenSky",
                  buckets=(0.5, 1, 2, 5, 10, 30, 60))
for type_erreur in ("reseau", "quota", "jeton"):
    ERREURS.labels(type_erreur)  # séries à 0 dès le démarrage : le graphique des erreurs n'est jamais vide

URL_ETATS = "https://opensky-network.org/api/states/all"
URL_JETON = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
TOPIC = "opensky-states"
ECHECS_MAX = 10  # appels ratés de suite (réseau, serveur) avant d'abandonner

# lamin, lomin, lamax, lomax (degrés)
ZONES = {
    "usa": (24.4, -125.0, 49.5, -66.9),   # États-Unis continentaux : 4 crédits
    "test": (31.6, -86.4, 35.6, -82.4),   # 4° x 4° autour d'Atlanta : 1 crédit
}
# Ordre des champs d'un « state vector » dans la réponse d'OpenSky (documentation REST)
CHAMPS = ["icao24", "callsign", "origin_country", "time_position", "last_contact", "longitude", "latitude",
          "baro_altitude", "on_ground", "velocity", "true_track", "vertical_rate", "sensors", "geo_altitude",
          "squawk", "spi", "position_source", "category"]

log = logging.getLogger("ingest_opensky")


class IdentifiantsRefuses(Exception):
    """Client API refusé : inutile de réessayer, il faut corriger .env."""


class OpenSky:
    """Client REST OpenSky ; gère le jeton OAuth2 (valable 30 min) et son renouvellement."""

    def __init__(self) -> None:
        self.client_id = os.getenv("OPENSKY_CLIENT_ID", "").strip()
        self.secret = os.getenv("OPENSKY_CLIENT_SECRET", "").strip()
        self.jeton, self.expire = None, 0.0
        self.session = requests.Session()

    @property
    def authentifie(self) -> bool:
        return bool(self.client_id and self.secret)

    def _entetes(self) -> dict:
        if not self.authentifie:
            return {}
        if time.time() > self.expire - 60:
            r = self.session.post(URL_JETON, data={"grant_type": "client_credentials", "client_id": self.client_id,
                                                   "client_secret": self.secret}, timeout=30)
            if r.status_code != 200:
                raise IdentifiantsRefuses(f"OpenSky refuse le client API (HTTP {r.status_code}) : vérifier "
                                   "OPENSKY_CLIENT_ID et OPENSKY_CLIENT_SECRET dans .env")
            reponse = r.json()
            self.jeton = reponse["access_token"]
            self.expire = time.time() + reponse.get("expires_in", 1800)
            log.info("Jeton OpenSky obtenu (valable %d min)", reponse.get("expires_in", 1800) // 60)
        return {"Authorization": f"Bearer {self.jeton}"}

    def etats(self, zone: tuple) -> tuple:
        """Renvoie (horodatage OpenSky, liste d'états, crédits restants) ; attend si le quota est épuisé."""
        lamin, lomin, lamax, lomax = zone
        params = {"lamin": lamin, "lomin": lomin, "lamax": lamax, "lomax": lomax, "extended": 1}
        for _ in range(3):
            with DUREE.time():
                r = self.session.get(URL_ETATS, params=params, headers=self._entetes(), timeout=60)
            if r.status_code == 401:           # jeton expiré : on en redemande un
                ERREURS.labels("jeton").inc()
                self.expire = 0
                continue
            if r.status_code == 429:
                ERREURS.labels("quota").inc()
                CREDITS.set(0)
                attente = int(r.headers.get("X-Rate-Limit-Retry-After-Seconds", 3600))
                log.warning("Quota OpenSky épuisé : reprise dans %.1f h", attente / 3600)
                time.sleep(attente)
                continue
            r.raise_for_status()
            reponse = r.json()
            return reponse["time"], reponse.get("states") or [], r.headers.get("X-Rate-Limit-Remaining")
        raise RuntimeError("OpenSky ne répond pas correctement après 3 essais")


def main() -> int:
    parser = argparse.ArgumentParser(description="OpenSky vers Kafka")
    parser.add_argument("--zone", choices=ZONES, default="usa")
    parser.add_argument("--intervalle", type=int, default=90, help="secondes entre deux appels (minimum 10)")
    parser.add_argument("--tours", type=int, default=0, help="nombre d'appels (0 = sans fin)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    intervalle = max(args.intervalle, 10)

    port = int(os.getenv("OPENSKY_METRICS_PORT", "8001"))
    if port:
        start_http_server(port, addr=os.getenv("METRICS_ADDR", "127.0.0.1"))
        log.info("Métriques Prometheus : http://127.0.0.1:%d/metrics", port)

    api = OpenSky()
    if not api.authentifie:
        log.warning("OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET absents de .env : mode anonyme (400 crédits par jour)")
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9094"),
                         "compression.type": "lz4", "linger.ms": 100})
    erreurs = []
    arret = []
    signal.signal(signal.SIGINT, lambda *_: arret.append(True))

    tour = echecs = 0
    while not arret and (args.tours == 0 or tour < args.tours):
        debut = time.time()
        try:
            instant, etats, restants = api.etats(ZONES[args.zone])
        except IdentifiantsRefuses as e:
            log.error("%s", e)
            return 1
        except (requests.RequestException, RuntimeError) as e:
            ERREURS.labels("reseau").inc()
            echecs += 1
            log.error("Appel OpenSky en échec (%d de suite) : %s", echecs, e)
            if echecs >= ECHECS_MAX:
                log.error("Arrêt après %d échecs consécutifs", echecs)
                return 1
            time.sleep(intervalle)
            continue
        echecs = 0
        recu = int(time.time())
        for etat in etats:
            message = dict(zip(CHAMPS, etat))
            message["callsign"] = (message["callsign"] or "").strip() or None
            message.update(snapshot_time=instant, ingested_at=recu)
            producer.produce(TOPIC, key=message["icao24"], value=json.dumps(message),
                             on_delivery=lambda err, _: err and erreurs.append(err))
            producer.poll(0)
        producer.flush(30)
        tour += 1
        en_vol = sum(1 for e in etats if not e[8])
        APPELS.inc()
        MESSAGES.inc(len(etats))
        AVIONS.labels("en_vol").set(en_vol)
        AVIONS.labels("au_sol").set(len(etats) - en_vol)
        DERNIER.set(time.time())
        INSTANT.set(instant)
        if restants is not None:
            CREDITS.set(float(restants))
        log.info("Tour %d : %d avions (%d en vol) envoyés dans %s | crédits restants : %s | erreurs Kafka : %d",
                 tour, len(etats), en_vol, TOPIC, restants if restants is not None else "?", len(erreurs))
        if erreurs:
            log.error("Kafka refuse des messages : %s", erreurs[-1])
            return 1
        while not arret and (args.tours == 0 or tour < args.tours) and time.time() - debut < intervalle:
            time.sleep(0.5)
    producer.flush(30)
    log.info("Arrêt après %d tours", tour)
    return 0


if __name__ == "__main__":
    sys.exit(main())
