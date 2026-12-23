"""A5 – Dépôt idempotent des fichiers bruts dans la zone bronze de HDFS.

Copie les fichiers préparés par openmeteo_archive.py dans une arborescence datée par
le jour d'ingestion, comme l'impose le sujet (/datalake/bronze/<source>/date=AAAA-MM-JJ/) :
    data/bronze/openmeteo_archive/annee=2020/dakar.json
    → hdfs:///datalake/bronze/openmeteo_archive/date=2026-12-12/annee=2020/dakar.json

Idempotence :
  - relancer le dépôt pour la même date réécrit les mêmes chemins (overwrite=true) :
    aucun doublon ;
  - un manifeste local (.depots_hdfs.manifest) retient la taille et la date de modification
    de chaque fichier déjà déposé : un fichier inchangé n'est pas redéposé les jours suivants.
    Seuls les fichiers nouveaux ou retéléchargés (l'année en cours) partent dans le dossier du jour ;
  - si une même année d'une localité existe sous plusieurs dates, le job bronze → silver
    ne garde que la plus récente.

Utilise l'API REST WebHDFS du NameNode (pas besoin d'installer Hadoop dans le conteneur).
À lancer depuis le réseau Docker, car le NameNode redirige l'écriture vers le DataNode
(http://datanode:9864), nom qui n'existe qu'à l'intérieur de ce réseau.

Usage :
    python -m ingestion.hdfs_bronze --local data/bronze --hdfs /datalake/bronze [--date AAAA-MM-JJ]
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import date
from pathlib import Path

import requests

from common.settings import datalake_hdfs_path, webhdfs_user

log = logging.getLogger("hdfs_bronze")


class WebHDFS:
    def __init__(self, url: str = "http://namenode:9870", utilisateur: str = "datapulse",
                 session: requests.Session | None = None):
        self.url = url.rstrip("/")
        self.utilisateur = utilisateur
        self.session = session or requests.Session()

    def _url(self, chemin: str) -> str:
        return f"{self.url}/webhdfs/v1{chemin}"

    def statut(self, chemin: str) -> dict | None:
        """Métadonnées d'un fichier HDFS, ou None s'il n'existe pas."""
        r = self.session.get(self._url(chemin), params={"op": "GETFILESTATUS", "user.name": self.utilisateur},
                             timeout=30)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()["FileStatus"]

    def ecrire(self, chemin: str, contenu: bytes) -> None:
        """Écrit (ou remplace) un fichier. WebHDFS procède en deux temps :
        le NameNode répond 307 avec l'adresse du DataNode, puis on envoie les données à ce DataNode."""
        params = {"op": "CREATE", "overwrite": "true", "user.name": self.utilisateur}
        r = self.session.put(self._url(chemin), params=params, allow_redirects=False, timeout=30)
        if r.status_code != 307:
            raise RuntimeError(f"WebHDFS CREATE {chemin} : HTTP {r.status_code} {r.text[:200]}")
        r = self.session.put(r.headers["Location"], data=contenu, timeout=300,
                             headers={"Content-Type": "application/octet-stream"})
        if r.status_code != 201:
            raise RuntimeError(f"WebHDFS écriture {chemin} : HTTP {r.status_code} {r.text[:200]}")


MANIFESTE = ".depots_hdfs.manifest"


def chemin_hdfs_date(racine_hdfs: str, relatif: Path, jour: date) -> str:
    """openmeteo_archive/annee=2020/dakar.json → <racine>/openmeteo_archive/date=<jour>/annee=2020/dakar.json"""
    source, *reste = relatif.parts
    return "/".join([racine_hdfs.rstrip("/"), source, f"date={jour.isoformat()}", *reste])


def lire_manifeste(racine_locale: Path) -> dict:
    try:
        return json.loads((racine_locale / MANIFESTE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def ecrire_manifeste(racine_locale: Path, manifeste: dict) -> None:
    chemin = racine_locale / MANIFESTE
    temporaire = chemin.with_name(chemin.name + ".tmp")
    temporaire.write_text(json.dumps(manifeste, indent=1, sort_keys=True), encoding="utf-8")
    os.replace(temporaire, chemin)


def deposer(client: WebHDFS, racine_locale: Path, racine_hdfs: str | None = None,
            jour: date | None = None, ignorer_identiques: bool = True) -> dict:
    """Dépose les fichiers .json nouveaux ou modifiés de racine_locale dans le dossier date=<jour>.

    Un fichier est sauté s'il a déjà été déposé tel quel (manifeste), ou si le fichier cible
    du jour existe déjà dans HDFS avec la même taille (relance de la même date).
    """
    jour = jour or date.today()
    racine_hdfs = racine_hdfs or datalake_hdfs_path("bronze")
    manifeste = lire_manifeste(racine_locale)
    bilan = {"deposes": 0, "identiques": 0}
    for fichier in sorted(racine_locale.rglob("*.json")):
        relatif = fichier.relative_to(racine_locale)
        cle = relatif.as_posix()
        infos = fichier.stat()
        empreinte = {"taille": infos.st_size, "mtime_ns": infos.st_mtime_ns}
        chemin_hdfs = chemin_hdfs_date(racine_hdfs, relatif, jour)
        if ignorer_identiques:
            deja = manifeste.get(cle, {})
            if {k: deja.get(k) for k in empreinte} == empreinte:
                bilan["identiques"] += 1
                continue
            existant = client.statut(chemin_hdfs)
            if existant is not None and existant.get("length") == infos.st_size:
                manifeste[cle] = {**empreinte, "hdfs": chemin_hdfs}
                bilan["identiques"] += 1
                continue
        client.ecrire(chemin_hdfs, fichier.read_bytes())
        manifeste[cle] = {**empreinte, "hdfs": chemin_hdfs}
        ecrire_manifeste(racine_locale, manifeste)  # après chaque fichier : reprise possible
        bilan["deposes"] += 1
        log.info("déposé %s (%d octets)", chemin_hdfs, infos.st_size)
    ecrire_manifeste(racine_locale, manifeste)
    return bilan


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--local", type=Path, default=Path(os.environ.get("STAGING_DIR", "data/bronze")))
    # /datalake/bronze en local, /datalake/g5/bronze sur le serveur UASZ (DATALAKE_DIR)
    p.add_argument("--hdfs", default=datalake_hdfs_path("bronze"))
    p.add_argument("--namenode", default=os.environ.get("WEBHDFS_URL", "http://namenode:9870"))
    p.add_argument("--utilisateur", default=webhdfs_user(), help="utilisateur WebHDFS (user.name)")
    p.add_argument("--date", type=date.fromisoformat, default=date.today(),
                   help="jour d'ingestion AAAA-MM-JJ (dossier date=…), par défaut aujourd'hui")
    p.add_argument("--tout-reecrire", action="store_true", help="réécrire même les fichiers identiques")
    p.add_argument("--referentiel", action="store_true",
                   help="déposer aussi ingestion/localites.csv dans <datalake>/ref/ (lu par les jobs Spark)")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = WebHDFS(args.namenode, utilisateur=args.utilisateur)
    if args.referentiel:
        # En local, le service hdfs-init s'en charge ; sur le serveur UASZ, c'est le DAG g5.
        source = Path(__file__).with_name("localites.csv")
        client.ecrire(datalake_hdfs_path("ref", "localites.csv"), source.read_bytes())
        log.info("référentiel déposé : %s", datalake_hdfs_path("ref", "localites.csv"))
    bilan = deposer(client, args.local, args.hdfs, jour=args.date,
                    ignorer_identiques=not args.tout_reecrire)
    log.info("Bilan : %s", bilan)
    return 0


if __name__ == "__main__":
    sys.exit(main())
