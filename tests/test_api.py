import pytest

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from api.main import app, get_db


class _FakeCursor(list):
    def sort(self, key, direction=1):
        return _FakeCursor(sorted(self, key=lambda d: (d.get(key) is None, d.get(key)), reverse=(direction == -1)))


class _FakeCollection:
    def __init__(self, docs):
        self._docs = docs

    def find(self, filtre=None, projection=None):
        filtre = filtre or {}
        out = []
        for doc in self._docs:
            match = True
            for k, v in filtre.items():
                if isinstance(v, dict) and "$gt" in v:
                    if not (doc.get(k, 0) > v["$gt"]):
                        match = False
                elif doc.get(k) != v:
                    match = False
            if match:
                if projection:
                    item = {k: doc[k] for k in projection if projection[k] == 1 and k in doc}
                else:
                    item = {k: val for k, val in doc.items() if k != "_id"}
                out.append(item)
        return _FakeCursor(out)


class _FakeDB:
    def __init__(self):
        self._cols = {
            "resume_regions": _FakeCollection([
                {
                    "_id": "Ziguinchor",
                    "region": "Ziguinchor",
                    "temp_actuelle_c": 34.0,
                    "temp_hist_moyenne_c": 30.0,
                    "ecart_temp_historique_c": 4.0,
                    "humidite_sol_moyenne": 0.11,
                    "humidite_air_actuelle_pct": 30.0,
                    "humidite_air_hist_moyenne_pct": 45.0,
                    "ecart_humidite_air_historique_pct": -15.0,
                    "statut_anomalie_climatique": "chaud_et_sec",
                    "nb_alertes_secheresse": 3,
                },
                {
                    "_id": "Dakar",
                    "region": "Dakar",
                    "temp_actuelle_c": 26.5,
                    "temp_hist_moyenne_c": 26.0,
                    "ecart_temp_historique_c": 0.5,
                    "humidite_sol_moyenne": 0.22,
                    "humidite_air_actuelle_pct": 70.0,
                    "humidite_air_hist_moyenne_pct": 68.0,
                    "ecart_humidite_air_historique_pct": 2.0,
                    "statut_anomalie_climatique": "normal",
                    "nb_alertes_secheresse": 0,
                },
            ])
        }

    def command(self, _cmd):
        return {"ok": 1}

    def __getitem__(self, name):
        return self._cols[name]


@pytest.fixture
def client():
    app.dependency_overrides[get_db] = lambda: _FakeDB()
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_health_et_api_health(client):
    for path in ("/health", "/api/health"):
        resp = client.get(path)
        assert resp.status_code == 200
        assert resp.json() == {"status": "ok", "mongodb": "ok"}


def test_trois_indicateurs_api(client):
    r1 = client.get("/api/indicateurs/regions?region=Ziguinchor")
    assert r1.status_code == 200
    assert r1.json()["count"] == 1

    r2 = client.get("/api/indicateurs/anomalies")
    assert r2.status_code == 200
    assert r2.json()["items"][0]["ecart_temp_historique_c"] == 4.0

    r3 = client.get("/api/indicateurs/alertes-secheresse")
    assert r3.status_code == 200
    assert r3.json()["total_alertes"] == 3
    assert r3.json()["regions_touchees"] == 1
