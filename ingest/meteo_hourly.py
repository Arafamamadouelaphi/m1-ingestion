"""Open-Meteo par journée : les observations horaires d'un lieu pour UNE date donnée.

C'est la version « orchestrable » du connecteur météo : on lui dit quel jour on veut, pas « maintenant ».
Relancer le même jour redonne les mêmes 24 lignes ; les relancer est sans danger (hash + UNIQUE).
Chaque heure est mise sous la même forme que le connecteur de la séance 3 (clé "current"),
pour que validate.py et transform/integration_meteo.sql s'appliquent tels quels.
"""
from datetime import date

import requests

from ingest.http import get_with_retry

URL = "https://api.open-meteo.com/v1/forecast"
SOURCE = "open-meteo"


def fetch_day(s: requests.Session, lieu: str, lat: float, lon: float, day: date) -> list[dict]:
    resp = get_with_retry(s, URL, params={
        "latitude": lat, "longitude": lon,
        "hourly": "temperature_2m,wind_speed_10m",
        "start_date": day.isoformat(), "end_date": day.isoformat(),
        "timezone": "UTC",
    })
    body = resp.json()
    hourly = body.get("hourly", {})
    items = []
    for t, temp, wind in zip(hourly.get("time", []), hourly.get("temperature_2m", []), hourly.get("wind_speed_10m", [])):
        items.append({
            "lieu": lieu,
            "latitude": body.get("latitude"),
            "longitude": body.get("longitude"),
            "current": {"time": t, "temperature_2m": temp, "wind_speed_10m": wind},
            "external_id": f"{lieu}@{t}",
        })
    return items
