import json
from pathlib import Path

DASHBOARD_JSON = Path(__file__).resolve().parents[1] / "dashboard" / "datapulse_t2_dashboard.json"


def test_dashboard_export_valide_avec_10_indicateurs():
    data = json.loads(DASHBOARD_JSON.read_text(encoding="utf-8"))
    assert data["refresh_interval_seconds"] <= 60
    cards = data["dashcards"]
    assert len(cards) == 10
    noms = [c["card"]["name"] for c in cards]
    assert not any("activité" in n.lower() for n in noms)  # mesure technique, pas un indicateur

    collections = {
        c["card"]["dataset_query"]["native"]["collection"]
        for c in cards
    }
    assert {"resume_regions", "indicateurs_temps_reel", "indicateurs_batch"}.issubset(collections)
