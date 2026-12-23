"""C6 (bonus) – API REST FastAPI exposant 3 indicateurs climat/agriculture et la route /health.

Routes servies à la racine (`/health`, `/indicateurs/...`) ET sous `/api`
(`/api/health`, `/api/indicateurs/...`) pour fonctionner derrière Caddy (`handle /api*`).
"""
from __future__ import annotations

import os
from functools import lru_cache
from typing import Any

from fastapi import APIRouter, Depends, FastAPI, Query


@lru_cache(maxsize=1)
def _client():
    """Un seul client par processus (pool de connexions) : l'API n'a que 192 Mo sur le serveur."""
    from pymongo import MongoClient

    uri = os.getenv("MONGO_URI")
    if uri:  # serveur UASZ : compte g5 fourni par la plateforme
        return MongoClient(uri, serverSelectionTimeoutMS=2000)
    return MongoClient(
        host=os.getenv("MONGO_HOST", "mongodb"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username=os.getenv("MONGO_USER") or os.getenv("MONGO_ROOT_USER", "admin"),
        password=os.getenv("MONGO_PASSWORD") or os.environ["MONGO_ROOT_PASSWORD"],
        authSource="admin",
        serverSelectionTimeoutMS=2000,
    )


def get_db():
    """Retourne la base MongoDB configurée (surchargeable dans les tests)."""
    return _client()[os.getenv("MONGO_DB", "datapulse")]


router = APIRouter()


@router.get("/health")
def health(db=Depends(get_db)) -> dict[str, Any]:
    """Vérifie la disponibilité de l'API et de MongoDB."""
    try:
        db.command("ping")
        mongo_status = "ok"
    except Exception:
        mongo_status = "unreachable"
    return {"status": "ok", "mongodb": mongo_status}


@router.get("/indicateurs/regions")
def indicateurs_regions(
    region: str | None = Query(default=None, description="Filtrer par région"),
    db=Depends(get_db),
) -> dict[str, Any]:
    """Indicateur 1 : derniers indicateurs temps réel par région."""
    filtre = {"region": region} if region else {}
    docs = list(db["resume_regions"].find(filtre, {"_id": 0}).sort("region", 1))
    return {"count": len(docs), "items": docs}


@router.get("/indicateurs/anomalies")
def indicateurs_anomalies(db=Depends(get_db)) -> dict[str, Any]:
    """Indicateurs croisés 6 et 7 : écarts Open-Meteo en direct vs normales ERA5 depuis 1990."""
    projection = {
        "_id": 0,
        "region": 1,
        "temp_actuelle_c": 1,
        "temp_hist_moyenne_c": 1,
        "ecart_temp_historique_c": 1,
        "humidite_air_actuelle_pct": 1,
        "humidite_air_hist_moyenne_pct": 1,
        "ecart_humidite_air_historique_pct": 1,
        "statut_anomalie_climatique": 1,
    }
    docs = list(db["resume_regions"].find({}, projection).sort("ecart_temp_historique_c", -1))
    return {"count": len(docs), "items": docs}


@router.get("/indicateurs/alertes-secheresse")
def indicateurs_alertes_secheresse(db=Depends(get_db)) -> dict[str, Any]:
    """Indicateur 3 : régions présentant des alertes sécheresse actives."""
    docs = list(
        db["resume_regions"]
        .find({"nb_alertes_secheresse": {"$gt": 0}}, {"_id": 0, "region": 1, "nb_alertes_secheresse": 1, "humidite_sol_moyenne": 1})
        .sort("nb_alertes_secheresse", -1)
    )
    total_alertes = sum(int(d.get("nb_alertes_secheresse", 0)) for d in docs)
    return {"total_alertes": total_alertes, "regions_touchees": len(docs), "items": docs}


app = FastAPI(title="DataPulse T2 API", version="1.0.0")
app.include_router(router)
app.include_router(router, prefix="/api")
