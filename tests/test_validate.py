"""La validation se teste sans API ni base : on lui donne des objets, on regarde ce qu'elle garde et pourquoi elle rejette."""
from datetime import timezone

from ingest.validate import MeteoObservation, split_valid

OK = {"latitude": 48.85, "longitude": 2.35, "current": {"time": "2026-12-13T07:00", "temperature_2m": 4.2, "wind_speed_10m": 12.5}}


def test_un_objet_correct_passe():
    valid, rejects = split_valid([OK])
    assert valid == [OK] and rejects == []


def test_temperature_impossible_est_rejetee_avec_la_raison():
    bad = {**OK, "current": {**OK["current"], "temperature_2m": 812}}
    valid, rejects = split_valid([bad])
    assert valid == []
    (obj, reason), = rejects
    assert obj is bad and reason.startswith("current.temperature_2m:")


def test_champ_manquant_est_rejete():
    bad = {"latitude": 48.85, "longitude": 2.35, "current": {"time": "2026-12-13T07:00", "wind_speed_10m": 3}}
    _, rejects = split_valid([bad])
    assert "current.temperature_2m" in rejects[0][1]


def test_type_faux_est_rejete():
    bad = {**OK, "current": {**OK["current"], "temperature_2m": "chaud"}}
    _, rejects = split_valid([bad])
    assert "temperature_2m" in rejects[0][1]


def test_un_rejet_ne_bloque_pas_les_autres():
    bad = {**OK, "latitude": 123}
    valid, rejects = split_valid([OK, bad, OK])
    assert len(valid) == 2 and len(rejects) == 1


def test_heure_sans_fuseau_devient_utc():
    obs = MeteoObservation.model_validate(OK)
    assert obs.current.time.tzinfo == timezone.utc
