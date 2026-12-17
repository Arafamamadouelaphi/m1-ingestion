from datetime import date

import requests
import responses

from ingest.meteo_hourly import URL, fetch_day
from ingest.validate import split_valid


@responses.activate
def test_une_journee_donne_une_ligne_par_heure():
    responses.get(URL, json={
        "latitude": 48.86, "longitude": 2.35,
        "hourly": {"time": ["2026-12-10T00:00", "2026-12-10T01:00", "2026-12-10T02:00"],
                   "temperature_2m": [3.1, 2.8, None],
                   "wind_speed_10m": [10.0, 11.5, 9.0]},
    })
    items = fetch_day(requests.Session(), "paris", 48.85, 2.35, date(2026, 12, 10))
    assert len(items) == 3
    assert items[0]["external_id"] == "paris@2026-12-10T00:00"
    assert items[1]["current"]["temperature_2m"] == 2.8
    # l'heure sans température ne passe pas le contrat : elle ira en dead-letter queue, les autres passent
    valid, rejects = split_valid(items)
    assert len(valid) == 2 and len(rejects) == 1
    assert "temperature_2m" in rejects[0][1]
    # la date demandée est bien celle envoyée à l'API
    assert responses.calls[0].request.params["start_date"] == "2026-12-10"
