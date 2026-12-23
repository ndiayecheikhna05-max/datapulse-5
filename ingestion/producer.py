"""A6 – Producteur Kafka : flux temps réel du thème T2 (climat et agriculture au Sénégal).

Deux sources dans le même topic (champ `type`) :
  - "capteur"   : capteurs agricoles SIMULÉS installés sur des parcelles appartenant à des
                  agriculteurs fictifs (humidité du sol, température, pluie…). Ce sont eux
                  qui assurent le débit continu (≥ 10 événements/s, réglable).
  - "prevision" : prévision Open-Meteo (conditions des 15 dernières minutes) pour les
                  14 chefs-lieux de région, appelée toutes les 15 minutes.

Format : JSON UTF-8, un objet par message, horodatage `ts_event` en UTC (ISO 8601).

Clé du message = région administrative.
  Kafka envoie tous les messages d'une même clé dans la même partition : les événements
  d'une région restent dans l'ordre, et les agrégations par région du streaming
  (fenêtres, indicateurs par région) lisent des données déjà regroupées. Avec 14 régions
  et 3 partitions, la charge reste répartie sur les 3 partitions.

Données personnelles : `agriculteur_id` identifie une personne (fictive ici). Il est
pseudonymisé dans le job bronze → silver (loi sénégalaise 2008-12), pas dans le flux brut.

Robustesse : attente de Kafka au démarrage, reconnexion automatique de librdkafka,
producteur idempotent (pas de doublon en cas de renvoi), arrêt propre sur SIGTERM.

Variables d'environnement : KAFKA_BOOTSTRAP (kafka:9092), KAFKA_TOPIC (evenements),
KAFKA_PARTITIONS (3), EVENEMENTS_PAR_SECONDE (15), NB_PARCELLES (60),
TAUX_ANOMALIES (0.01), PERIODE_PREVISION_S (900).
"""
from __future__ import annotations

import json
import logging
import math
import os
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

import requests

from ingestion.localites import Localite, charger_localites, chefs_lieux_de_region

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
VARIABLES_PREVISION = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
CULTURES = ["arachide", "mil", "riz", "maïs", "sorgho", "niébé", "oignon"]
MOIS_HIVERNAGE = {6, 7, 8, 9, 10}

log = logging.getLogger("producer")


# ---------------------------------------------------------------- génération des événements
@dataclass
class Parcelle:
    parcelle_id: str
    agriculteur_id: str
    culture: str
    localite: Localite
    humidite_sol: float = field(default=0.25)  # m³/m³, évolue comme une marche aléatoire


def creer_parcelles(localites: list[Localite], nombre: int, rng: random.Random) -> list[Parcelle]:
    """Parcelles fictives réparties sur toutes les localités ; un agriculteur peut en avoir plusieurs."""
    parcelles = []
    for i in range(nombre):
        loc = localites[i % len(localites)]
        parcelles.append(Parcelle(
            parcelle_id=f"PARC-{i + 1:04d}",
            agriculteur_id=f"AGR-{rng.randint(1, nombre * 2 // 3 or 1):05d}",
            culture=rng.choice(CULTURES),
            localite=loc,
            humidite_sol=rng.uniform(0.10, 0.35),
        ))
    return parcelles


def horodatage(instant: datetime) -> str:
    return instant.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def mesure_capteur(parcelle: Parcelle, maintenant: datetime, rng: random.Random,
                   taux_anomalies: float = 0.0) -> dict:
    """Mesure simulée plausible : cycle jour/nuit, nord plus chaud, pluie surtout en hivernage."""
    heure = maintenant.hour + maintenant.minute / 60
    nord = parcelle.localite.latitude - 12.5  # 0 en Casamance, ~4 dans la vallée du fleuve
    temperature = 26 + 0.9 * nord + 6 * math.sin(2 * math.pi * (heure - 9) / 24) + rng.gauss(0, 0.8)

    p_pluie = 0.05 if maintenant.month in MOIS_HIVERNAGE else 0.003
    pluie = round(rng.expovariate(1 / 4), 1) if rng.random() < p_pluie else 0.0
    parcelle.humidite_sol = min(0.45, max(0.05, parcelle.humidite_sol - 0.0005 + pluie * 0.01
                                          + rng.gauss(0, 0.002)))
    humidite_air = min(100.0, max(5.0, 70 - 2.2 * (temperature - 26) + rng.gauss(0, 4) + pluie * 3))

    evenement = {
        "event_id": str(uuid.uuid4()),
        "type": "capteur",
        "source": "capteur_simule",
        "ts_event": horodatage(maintenant),
        "region": parcelle.localite.region,
        "localite_code": parcelle.localite.code,
        "parcelle_id": parcelle.parcelle_id,
        "agriculteur_id": parcelle.agriculteur_id,
        "culture": parcelle.culture,
        "temperature_c": round(temperature, 2),
        "humidite_air_pct": round(humidite_air, 1),
        "humidite_sol_m3m3": round(parcelle.humidite_sol, 3),
        "precipitation_mm": pluie,
        "vent_kmh": round(abs(rng.gauss(12, 5)), 1),
    }
    if rng.random() < taux_anomalies:
        injecter_anomalie(evenement, rng)
    return evenement


def injecter_anomalie(evenement: dict, rng: random.Random) -> None:
    """Quelques mesures défectueuses, comme avec de vrais capteurs : elles doivent finir
    dans la table quarantaine du job bronze → silver."""
    defaut = rng.choice(["valeur_manquante", "hors_bornes", "region_absente"])
    if defaut == "valeur_manquante":
        evenement["temperature_c"] = None
    elif defaut == "hors_bornes":
        evenement["humidite_sol_m3m3"] = -1.0
    else:
        evenement["region"] = None


def evenements_prevision(reponse: list[dict] | dict, localites: list[Localite], maintenant: datetime) -> list[dict]:
    """Transforme la réponse multi-points d'Open-Meteo (une entrée par localité, dans l'ordre)."""
    points = reponse if isinstance(reponse, list) else [reponse]
    evenements = []
    for loc, point in zip(localites, points):
        courant = point["current"]
        evenements.append({
            "event_id": str(uuid.uuid4()),
            "type": "prevision",
            "source": "open-meteo-forecast",
            "ts_event": courant["time"] + ":00Z" if len(courant["time"]) == 16 else courant["time"],
            "ts_emission": horodatage(maintenant),
            "region": loc.region,
            "localite_code": loc.code,
            "parcelle_id": None,
            "agriculteur_id": None,
            "culture": None,
            "temperature_c": courant.get("temperature_2m"),
            "humidite_air_pct": courant.get("relative_humidity_2m"),
            "humidite_sol_m3m3": None,
            "precipitation_mm": courant.get("precipitation"),
            "vent_kmh": courant.get("wind_speed_10m"),
        })
    return evenements


def recuperer_previsions(session: requests.Session, localites: list[Localite]) -> list[dict] | dict:
    """Un seul appel pour toutes les localités (coordonnées séparées par des virgules)."""
    params = {
        "latitude": ",".join(str(l.latitude) for l in localites),
        "longitude": ",".join(str(l.longitude) for l in localites),
        "current": ",".join(VARIABLES_PREVISION),
        "timezone": "UTC",
    }
    r = session.get(FORECAST_URL, params=params, timeout=30)
    r.raise_for_status()
    return r.json()


def cle(evenement: dict) -> bytes:
    """Clé Kafka = région (voir l'explication en tête de fichier)."""
    return (evenement.get("region") or "inconnue").encode("utf-8")


def valeur(evenement: dict) -> bytes:
    return json.dumps(evenement, ensure_ascii=False).encode("utf-8")


# ---------------------------------------------------------------- Kafka
def creer_topic(bootstrap: str, topic: str, partitions: int) -> None:
    """Crée le topic s'il n'existe pas ; attend que Kafka soit joignable."""
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    while True:
        try:
            existants = admin.list_topics(timeout=10).topics
            break
        except KafkaException as exc:
            log.warning("Kafka injoignable (%s), nouvel essai dans 5 s", exc)
            time.sleep(5)
    if topic in existants:
        log.info("Topic %s déjà présent (%d partitions)", topic, len(existants[topic].partitions))
        return
    futur = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic]
    try:
        futur.result()
        log.info("Topic %s créé avec %d partitions", topic, partitions)
    except KafkaException as exc:
        if "TOPIC_ALREADY_EXISTS" not in str(exc):
            # Plateforme partagée : les topics sont créés par l'enseignante (gN.events). Sans
            # droit de création, on continue : l'envoi échouera seulement si le topic manque.
            log.warning("Création du topic %s impossible : %s", topic, exc)


def creer_producteur(bootstrap: str):
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "datapulse-producer",
        "acks": "all",
        "enable.idempotence": True,          # pas de doublon si un envoi est rejoué
        "linger.ms": 50,                     # regroupe les messages par petits lots
        "compression.type": "lz4",
        "reconnect.backoff.ms": 1000,
        "reconnect.backoff.max.ms": 10000,
        "error_cb": lambda err: log.warning("Kafka : %s", err),
    })


class Compteurs:
    def __init__(self):
        self.envoyes = 0
        self.erreurs = 0

    def rapport_livraison(self, err, _msg):
        if err is not None:
            self.erreurs += 1
            log.error("Échec de livraison : %s", err)


def envoyer(producteur, topic: str, evenement: dict, compteurs: Compteurs) -> None:
    while True:
        try:
            producteur.produce(topic, key=cle(evenement), value=valeur(evenement),
                               on_delivery=compteurs.rapport_livraison)
            compteurs.envoyes += 1
            return
        except BufferError:  # file d'attente locale pleine (Kafka lent ou en reconnexion)
            producteur.poll(0.5)


# ---------------------------------------------------------------- boucle principale
def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    # Serveur UASZ : KAFKA_TOPIC=g5.events (ou KAFKA_TOPIC_PREFIX=g5.) ; en local : evenements.
    prefixe = os.environ.get("KAFKA_TOPIC_PREFIX", "")
    topic = os.environ.get("KAFKA_TOPIC") or (f"{prefixe}events" if prefixe else "evenements")
    partitions = int(os.environ.get("KAFKA_PARTITIONS", "3"))
    debit = float(os.environ.get("EVENEMENTS_PAR_SECONDE", "15"))
    nb_parcelles = int(os.environ.get("NB_PARCELLES", "60"))
    taux_anomalies = float(os.environ.get("TAUX_ANOMALIES", "0.01"))
    periode_prevision = float(os.environ.get("PERIODE_PREVISION_S", "900"))

    rng = random.Random(42)  # parcelles et agriculteurs identiques à chaque démarrage
    localites = charger_localites()
    regions = chefs_lieux_de_region(localites)
    parcelles = creer_parcelles(localites, nb_parcelles, rng)

    creer_topic(bootstrap, topic, partitions)
    producteur = creer_producteur(bootstrap)
    compteurs = Compteurs()
    session = requests.Session()
    session.headers["User-Agent"] = "datapulse-etudiant/1.0"

    actif = True

    def arreter(*_):
        nonlocal actif
        actif = False

    signal.signal(signal.SIGTERM, arreter)
    signal.signal(signal.SIGINT, arreter)

    intervalle = 1.0 / debit
    prochain_envoi = time.monotonic()
    prochaine_prevision = time.monotonic()
    prochain_rapport = time.monotonic() + 30
    log.info("Production vers %s/%s : %.0f événements/s, %d parcelles", bootstrap, topic, debit, nb_parcelles)

    while actif:
        maintenant = time.monotonic()
        if maintenant >= prochaine_prevision:
            try:
                for evt in evenements_prevision(recuperer_previsions(session, regions), regions,
                                                datetime.now(timezone.utc)):
                    envoyer(producteur, topic, evt, compteurs)
                prochaine_prevision = maintenant + periode_prevision
                log.info("Prévisions envoyées pour %d chefs-lieux de région", len(regions))
            except (requests.RequestException, KeyError, ValueError) as exc:
                log.warning("Prévisions indisponibles (%s), nouvel essai dans 60 s", exc)
                prochaine_prevision = maintenant + 60

        evt = mesure_capteur(rng.choice(parcelles), datetime.now(timezone.utc), rng, taux_anomalies)
        envoyer(producteur, topic, evt, compteurs)
        producteur.poll(0)

        if maintenant >= prochain_rapport:
            log.info("%d événements envoyés, %d échecs de livraison", compteurs.envoyes, compteurs.erreurs)
            prochain_rapport = maintenant + 30

        prochain_envoi += intervalle
        retard = prochain_envoi - time.monotonic()
        if retard > 0:
            time.sleep(retard)
        else:
            prochain_envoi = time.monotonic()  # ne pas accumuler de retard

    log.info("Arrêt : envoi des messages en attente…")
    producteur.flush(10)
    log.info("Terminé : %d événements envoyés, %d échecs", compteurs.envoyes, compteurs.erreurs)
    return 0


if __name__ == "__main__":
    sys.exit(main())
