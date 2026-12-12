"""Tests de l'ingestion (A4, A5, A6) – sans réseau, sans Kafka, sans HDFS."""
import json
import random
from datetime import date, datetime, timezone

import pytest

from ingestion import hdfs_bronze, openmeteo_archive as archive
from ingestion.localites import charger_localites, chefs_lieux_de_region
from ingestion.producer import cle, creer_parcelles, evenements_prevision, mesure_capteur

LOCALITES = charger_localites()
AUJOURD_HUI = date(2026, 12, 3)


# ------------------------------------------------------------------ référentiel
def test_referentiel_46_departements_14_regions():
    assert len(LOCALITES) == 46
    assert len({l.code for l in LOCALITES}) == 46
    assert len({l.region for l in LOCALITES}) == 14
    assert len(chefs_lieux_de_region(LOCALITES)) == 14
    for l in LOCALITES:  # toutes les coordonnées sont au Sénégal
        assert 12.0 <= l.latitude <= 16.8 and -17.6 <= l.longitude <= -11.3, l.code


# ------------------------------------------------------------------ A4 téléchargement
class FausseReponse:
    def __init__(self, statut, corps):
        self.status_code = statut
        self.content = corps if isinstance(corps, bytes) else json.dumps(corps).encode()
        self.text = self.content.decode()


class FausseSession:
    """Renvoie une année complète de données horaires et compte les appels."""

    def __init__(self, reponses=None):
        self.appels = []
        self.reponses = list(reponses or [])

    def get(self, url, params=None, timeout=None):
        self.appels.append(params)
        if self.reponses:
            return self.reponses.pop(0)
        debut, fin = date.fromisoformat(params["start_date"]), date.fromisoformat(params["end_date"])
        heures = [f"h{i}" for i in range(((fin - debut).days + 1) * 24)]
        return FausseReponse(200, {"hourly": {"time": heures, "temperature_2m": [25.0] * len(heures)}})


def test_periode_annee_passee_en_cours_et_future():
    assert archive.periode(2020, AUJOURD_HUI) == (date(2020, 1, 1), date(2020, 12, 31))
    assert archive.periode(2026, AUJOURD_HUI) == (date(2026, 1, 1), date(2026, 11, 27))
    assert archive.periode(2027, AUJOURD_HUI) is None


def test_telechargement_idempotent(tmp_path):
    """Relancer ne retélécharge pas les années passées complètes et ne crée aucun doublon."""
    locs = LOCALITES[:2]
    session = FausseSession()
    bilan1 = archive.executer(locs, range(2024, 2027), tmp_path, AUJOURD_HUI, session, attendre=lambda s: None)
    fichiers1 = sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*.json"))
    assert bilan1["telecharges"] == 6 and len(fichiers1) == 6

    session2 = FausseSession()
    bilan2 = archive.executer(locs, range(2024, 2027), tmp_path, AUJOURD_HUI, session2, attendre=lambda s: None)
    fichiers2 = sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*.json"))
    assert bilan2["telecharges"] == 2                      # seule l'année en cours est rafraîchie
    assert {a["start_date"][:4] for a in session2.appels} == {"2026"}
    assert fichiers2 == fichiers1                          # mêmes fichiers, aucun doublon
    assert not list(tmp_path.rglob("*.tmp"))               # aucune écriture à moitié faite


def test_quota_journalier_arrete_proprement(tmp_path):
    session = FausseSession([FausseReponse(429, b'{"reason": "Daily API request limit exceeded"}')])
    bilan = archive.executer(LOCALITES[:3], range(2020, 2021), tmp_path, AUJOURD_HUI, session,
                             attendre=lambda s: None)
    assert bilan["quota_atteint"] and bilan["telecharges"] == 0 and bilan["restants"] == 3


def test_reessaie_apres_erreur_temporaire(tmp_path):
    pauses = []
    session = FausseSession([FausseReponse(503, b"indisponible"), FausseReponse(429, b"minutely limit")])
    contenu = archive.telecharger(session, LOCALITES[0], date(2020, 1, 1), date(2020, 1, 2), attendre=pauses.append)
    assert "hourly" in json.loads(contenu) and len(session.appels) == 3 and len(pauses) == 2


# ------------------------------------------------------------------ A5 dépôt HDFS
class FauxWebHDFS:
    def __init__(self):
        self.fichiers = {}

    def statut(self, chemin):
        return {"length": len(self.fichiers[chemin])} if chemin in self.fichiers else None

    def ecrire(self, chemin, contenu):
        self.fichiers[chemin] = contenu  # overwrite=true : remplace, ne duplique pas


def test_depot_hdfs_idempotent_et_date(tmp_path):
    archive.executer(LOCALITES[:2], range(2025, 2026), tmp_path, AUJOURD_HUI, FausseSession(), attendre=lambda s: None)
    hdfs = FauxWebHDFS()
    jour = date(2026, 12, 12)
    assert hdfs_bronze.deposer(hdfs, tmp_path, "/datalake/bronze", jour) == {"deposes": 2, "identiques": 0}
    # Arborescence imposée : /datalake/bronze/<source>/date=AAAA-MM-JJ/
    assert "/datalake/bronze/openmeteo_archive/date=2026-12-12/annee=2025/dakar.json" in hdfs.fichiers
    # Relance pour la même date : rien n'est redéposé, aucun doublon.
    assert hdfs_bronze.deposer(hdfs, tmp_path, "/datalake/bronze", jour) == {"deposes": 0, "identiques": 2}
    # Manifeste perdu, même date : les fichiers du jour sont reconnus dans HDFS.
    (tmp_path / hdfs_bronze.MANIFESTE).unlink()
    assert hdfs_bronze.deposer(hdfs, tmp_path, "/datalake/bronze", jour) == {"deposes": 0, "identiques": 2}
    # Le lendemain, des fichiers inchangés ne sont pas recopiés.
    assert hdfs_bronze.deposer(hdfs, tmp_path, "/datalake/bronze", date(2026, 12, 13)) == {"deposes": 0, "identiques": 2}
    assert len(hdfs.fichiers) == 2


def test_depot_hdfs_fichier_retelecharge_va_dans_le_dossier_du_jour(tmp_path):
    archive.executer(LOCALITES[:1], range(2025, 2026), tmp_path, AUJOURD_HUI, FausseSession(), attendre=lambda s: None)
    hdfs = FauxWebHDFS()
    hdfs_bronze.deposer(hdfs, tmp_path, "/datalake/bronze", date(2026, 12, 12))
    fichier = next(tmp_path.rglob("*.json"))
    fichier.write_bytes(fichier.read_bytes() + b" ")  # année en cours retéléchargée
    assert hdfs_bronze.deposer(hdfs, tmp_path, "/datalake/bronze", date(2026, 12, 13)) == {"deposes": 1, "identiques": 0}
    assert sorted(hdfs.fichiers) == [
        "/datalake/bronze/openmeteo_archive/date=2026-12-12/annee=2025/dakar.json",
        "/datalake/bronze/openmeteo_archive/date=2026-12-13/annee=2025/dakar.json",
    ]


def test_webhdfs_ecrit_en_deux_temps_avec_overwrite():
    class Session:
        def __init__(self):
            self.puts = []

        def put(self, url, params=None, data=None, allow_redirects=True, timeout=None, headers=None):
            self.puts.append((url, params, data))
            if params:  # 1re étape : le NameNode redirige vers le DataNode
                return type("R", (), {"status_code": 307, "headers": {"Location": "http://datanode:9864/x"}})()
            return type("R", (), {"status_code": 201, "text": ""})()

    session = Session()
    hdfs_bronze.WebHDFS("http://namenode:9870", session=session).ecrire("/datalake/bronze/a.json", b"{}")
    (url1, params1, _), (url2, _, data2) = session.puts
    assert url1 == "http://namenode:9870/webhdfs/v1/datalake/bronze/a.json"
    assert params1["op"] == "CREATE" and params1["overwrite"] == "true"
    assert url2 == "http://datanode:9864/x" and data2 == b"{}"


# ------------------------------------------------------------------ A6 producteur
CHAMPS = {"event_id", "type", "source", "ts_event", "region", "localite_code", "parcelle_id",
          "agriculteur_id", "temperature_c", "humidite_air_pct", "humidite_sol_m3m3",
          "precipitation_mm", "vent_kmh"}


def test_mesure_capteur_complete_et_cle_region():
    rng = random.Random(1)
    parcelle = creer_parcelles(LOCALITES, 10, rng)[0]
    evt = mesure_capteur(parcelle, datetime(2026, 8, 15, 14, 0, tzinfo=timezone.utc), rng)
    assert CHAMPS <= evt.keys()
    assert evt["type"] == "capteur" and evt["ts_event"].endswith("Z")
    assert 10 < evt["temperature_c"] < 50 and 0.05 <= evt["humidite_sol_m3m3"] <= 0.45
    assert cle(evt) == parcelle.localite.region.encode()


def test_anomalies_injectees_pour_la_quarantaine():
    rng = random.Random(2)
    parcelles = creer_parcelles(LOCALITES, 20, rng)
    maintenant = datetime(2026, 1, 10, 9, tzinfo=timezone.utc)
    evts = [mesure_capteur(rng.choice(parcelles), maintenant, rng, taux_anomalies=0.2) for _ in range(500)]
    anomalies = [e for e in evts if e["temperature_c"] is None or e["region"] is None
                 or e["humidite_sol_m3m3"] == -1.0]
    assert 50 < len(anomalies) < 150
    assert cle({"region": None}) == b"inconnue"


def test_evenements_prevision_multi_points():
    regions = chefs_lieux_de_region(LOCALITES)[:2]
    reponse = [{"current": {"time": "2026-12-03T22:15", "temperature_2m": 24.1, "relative_humidity_2m": 58,
                            "precipitation": 0.0, "wind_speed_10m": 9.4}},
               {"current": {"time": "2026-12-03T22:15", "temperature_2m": 26.2, "relative_humidity_2m": 61,
                            "precipitation": 0.0, "wind_speed_10m": 12.0}}]
    evts = evenements_prevision(reponse, regions, datetime(2026, 12, 3, 22, 20, tzinfo=timezone.utc))
    assert [e["region"] for e in evts] == [r.region for r in regions]
    assert evts[0]["ts_event"] == "2026-12-03T22:15:00Z" and evts[1]["temperature_c"] == 26.2
    assert all(CHAMPS <= e.keys() and e["type"] == "prevision" for e in evts)
