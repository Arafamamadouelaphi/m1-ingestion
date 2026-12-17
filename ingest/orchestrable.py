"""Les étapes du pipeline, appelables par le DAG. Aucune n'importe Airflow : chacune se teste seule.

Chaque étape reçoit son intervalle logique et lit / écrit des fichiers dans DATA_DIR.
Ce qu'elle renvoie est petit (chemins, compteurs) : c'est ce que le DAG passe par XCom.
"""
import json
import logging
import os
from pathlib import Path

import requests

from ingest import meteo_hourly, pg_commandes
from ingest.intervalle import verifier_intervalle
from ingest.validate import split_valid

log = logging.getLogger("pipeline")


def data_dir() -> Path:
    return Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))


def _ecrire(chemin: Path, objets) -> str:
    chemin.parent.mkdir(parents=True, exist_ok=True)
    chemin.write_text(json.dumps(objets, default=str, ensure_ascii=False), encoding="utf-8")
    return str(chemin)


def _lire(chemin: str):
    return json.loads(Path(chemin).read_text(encoding="utf-8"))


# ---------- 1. Extraction : une fonction par source, toutes pilotées par l'intervalle ----------

def extraire_meteo(lieu: dict, start, end, session=None) -> dict:
    """Les 24 observations horaires d'un lieu pour le jour de l'intervalle."""
    start, end = verifier_intervalle(start, end)
    jour = start.date()
    items = meteo_hourly.fetch_day(session or requests.Session(), lieu["nom"], lieu["latitude"], lieu["longitude"], jour)
    chemin = _ecrire(data_dir() / "raw" / "meteo" / f"{jour}" / f"{lieu['nom']}.json", items)
    log.info("meteo %s %s : %d observations -> %s", lieu["nom"], jour, len(items), chemin)
    return {"source": "meteo", "chemin": chemin, "nb": len(items), "jour": str(jour)}


def extraire_commandes(start, end, conn=None) -> dict:
    """Les versions de commandes modifiées dans l'intervalle (PostgreSQL)."""
    start, end = verifier_intervalle(start, end)
    if conn is None:
        with pg_commandes.connect_pg() as c:
            lignes = pg_commandes.fetch_between(c, start, end)
    else:
        lignes = pg_commandes.fetch_between(conn, start, end)
    chemin = _ecrire(data_dir() / "raw" / "commandes" / f"{start.date()}.json", lignes)
    log.info("commandes [%s, %s[ : %d lignes -> %s", start, end, len(lignes), chemin)
    return {"source": "commandes", "chemin": chemin, "nb": len(lignes), "jour": str(start.date())}


def source_desactivee(source: str, start, end) -> dict:
    """Source coupée dans la config : un fichier vide, pour que la suite du DAG reste la même."""
    start, end = verifier_intervalle(start, end)
    chemin = _ecrire(data_dir() / "raw" / source / f"{start.date()}.json", [])
    log.info("%s désactivée dans la config : rien à extraire pour [%s, %s[", source, start, end)
    return {"source": source, "chemin": chemin, "nb": 0, "jour": str(start.date())}


# ---------- 2. Validation : on sépare les valides des rejets, dans deux fichiers ----------

def valider(extrait: dict) -> dict:
    items = _lire(extrait["chemin"])
    if extrait["source"] == "meteo":
        valides, rejets = split_valid(items)
    else:  # commandes : contrôle minimal, la table source est déjà typée
        valides = [i for i in items if i.get("id") is not None and i.get("updated_at")]
        rejets = [(i, "id ou updated_at manquant") for i in items if i not in valides]
    base = Path(extrait["chemin"]).with_suffix("")
    return {"source": extrait["source"], "jour": extrait["jour"],
            "chemin_valides": _ecrire(Path(f"{base}.valides.json"), valides),
            "chemin_rejets": _ecrire(Path(f"{base}.rejets.json"), [[o, r] for o, r in rejets]),
            "nb_valides": len(valides), "nb_rejets": len(rejets)}


# ---------- 3. Chargement en staging : hash + UNIQUE, donc relançable sans doublon ----------

def charger_staging(valides: list[dict], run_id: str, conn) -> dict:
    """Charge tous les fichiers validés. Renvoie les compteurs (insérés, doublons, rejetés)."""
    from ingest.meteo import store_rejects  # import ici : meteo.py importe oracledb
    from ingest.store import store_items
    total = {"inseres": 0, "doublons": 0, "rejetes": 0}
    for v in valides:
        items = _lire(v["chemin_valides"])
        if v["source"] == "meteo":
            ins, dup = store_items(conn, "meteo_raw", meteo_hourly.SOURCE, meteo_hourly.URL, items, "external_id", run_id)
            store_rejects(conn, [(o, r) for o, r in _lire(v["chemin_rejets"])], run_id)
        else:
            ins, dup = store_items(conn, "commandes_raw", pg_commandes.SOURCE, pg_commandes.ENDPOINT, items, "external_id", run_id)
        total["inseres"] += ins
        total["doublons"] += dup
        total["rejetes"] += v["nb_rejets"]
    log.info("staging (run %s) : %s", run_id, total)
    return total
