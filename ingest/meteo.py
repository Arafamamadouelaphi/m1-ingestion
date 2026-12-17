"""Connecteur Open-Meteo avec validation à l'entrée et dead-letter queue.

Lancer :  python -m ingest.meteo
Plusieurs lieux : un appel par lieu, une ligne de staging par observation.
"""
import json
import logging
import uuid
from datetime import datetime, timezone

import requests

from ingest.db import connect
from ingest.http import get_with_retry
from ingest.store import store_items
from ingest.validate import split_valid

log = logging.getLogger("meteo")
URL = "https://api.open-meteo.com/v1/forecast"
LIEUX = {"paris": (48.85, 2.35), "lyon": (45.76, 4.84), "marseille": (43.30, 5.37)}
SOURCE = "open-meteo"


def fetch(s: requests.Session) -> list[dict]:
    items = []
    for nom, (lat, lon) in LIEUX.items():
        resp = get_with_retry(s, URL, params={"latitude": lat, "longitude": lon,
                                              "current": "temperature_2m,wind_speed_10m",
                                              "timezone": "UTC"})
        obj = resp.json()
        obj["lieu"] = nom                      # un champ à nous, en plus du brut : utile, et inoffensif
        items.append(obj)
    return items


def store_rejects(conn, rejects: list[tuple[dict, str]], run_id: str):
    with conn.cursor() as cur:
        for obj, reason in rejects:
            cur.execute(
                "INSERT INTO meteo_rejects (source, endpoint, run_id, reason, payload) VALUES (:1, :2, :3, :4, :5)",
                [SOURCE, URL, run_id, reason, json.dumps(obj, sort_keys=True, default=str)],
            )
    conn.commit()


def run():
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    items = fetch(requests.Session())
    valid, rejects = split_valid(items)
    for item in valid:                         # external_id = lieu + instant de mesure
        item["external_id"] = f"{item['lieu']}@{item['current']['time']}"
    with connect() as conn:
        ins, dup = store_items(conn, "meteo_raw", SOURCE, URL, valid, id_field="external_id", run_id=run_id)
        store_rejects(conn, rejects, run_id)
    print(f"run {run_id} : {len(items)} lus, {ins} insérés, {dup} doublons, {len(rejects)} rejetés")
    for obj, reason in rejects:
        log.warning("rejet %s : %s", obj.get("lieu"), reason)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run()
