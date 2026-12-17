"""TP 4 : les connecteurs et les étapes reçoivent leur intervalle, jamais l'heure courante.

Tout se teste sans Airflow, sans réseau et sans base (curseurs simulés, API simulée par responses).
"""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import requests
import responses

from ingest import orchestrable, pg_commandes
from ingest.alertes import ecrire_alerte, ligne_alerte
from ingest.intervalle import verifier_intervalle
from ingest.meteo_hourly import URL

DEBUT = datetime(2026, 12, 5, tzinfo=timezone.utc)
FIN = DEBUT + timedelta(days=1)


# ------------------------------------------------------------------ intervalle

def test_intervalle_absent_est_refuse():
    with pytest.raises(ValueError):
        verifier_intervalle(None, FIN)


def test_intervalle_inverse_est_refuse():
    with pytest.raises(ValueError):
        verifier_intervalle(FIN, DEBUT)


def test_intervalle_converti_en_utc_sans_fuseau():
    paris = timezone(timedelta(hours=1))
    debut, fin = verifier_intervalle(datetime(2026, 12, 5, 1, 0, tzinfo=paris), datetime(2026, 12, 6, 1, 0, tzinfo=paris))
    assert debut == datetime(2026, 12, 5, 0, 0) and debut.tzinfo is None


# ------------------------------------------------------------------ PostgreSQL : fetch_between

class FakeCursor:
    description = [("id",), ("updated_at",)]
    def __init__(self): self.appels = []
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def execute(self, sql, params): self.appels.append((sql, params))
    def fetchall(self): return [(42, datetime(2026, 12, 5, 10, 0))]


class FakeConn:
    def __init__(self): self.cur = FakeCursor()
    def cursor(self): return self.cur


def test_fetch_between_envoie_l_intervalle_demande():
    conn = FakeConn()
    lignes = pg_commandes.fetch_between(conn, DEBUT, FIN)
    sql, params = conn.cur.appels[0]
    assert params == {"start": datetime(2026, 12, 5), "end": datetime(2026, 12, 6)}
    assert "updated_at >= %(start)s" in sql and "updated_at < %(end)s" in sql
    assert lignes == [{"id": 42, "updated_at": datetime(2026, 12, 5, 10, 0), "external_id": "42"}]


# ------------------------------------------------------------------ météo : extraction par intervalle

@responses.activate
def test_extraire_meteo_demande_le_jour_de_l_intervalle(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    responses.get(URL, json={"latitude": 48.86, "longitude": 2.35,
                             "hourly": {"time": ["2026-12-05T00:00"], "temperature_2m": [3.0], "wind_speed_10m": [9.0]}})
    lieu = {"nom": "paris", "latitude": 48.85, "longitude": 2.35}
    res = orchestrable.extraire_meteo(lieu, DEBUT, FIN, session=requests.Session())
    params = responses.calls[0].request.params
    assert params["start_date"] == "2026-12-05" and params["end_date"] == "2026-12-05"
    assert res["nb"] == 1 and res["jour"] == "2026-12-05"
    assert json.loads(Path(res["chemin"]).read_text())[0]["external_id"] == "paris@2026-12-05T00:00"


def test_source_desactivee_donne_un_fichier_vide_du_bon_jour(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    res = orchestrable.source_desactivee("commandes", DEBUT, FIN)
    assert res["nb"] == 0 and res["jour"] == "2026-12-05"
    assert json.loads(Path(res["chemin"]).read_text()) == []


# ------------------------------------------------------------------ validation : fichiers et compteurs

def test_valider_separe_valides_et_rejets(tmp_path):
    ok = {"latitude": 48.85, "longitude": 2.35, "current": {"time": "2026-12-05T07:00", "temperature_2m": 4.2, "wind_speed_10m": 12.5}}
    ko = {**ok, "current": {**ok["current"], "temperature_2m": None}}
    brut = tmp_path / "paris.json"
    brut.write_text(json.dumps([ok, ko]))
    res = orchestrable.valider({"source": "meteo", "chemin": str(brut), "nb": 2, "jour": "2026-12-05"})
    assert (res["nb_valides"], res["nb_rejets"]) == (1, 1)
    assert json.loads(Path(res["chemin_valides"]).read_text()) == [ok]


# ------------------------------------------------------------------ callback d'alerte

class FakeTI:
    dag_id, task_id, run_id, try_number = "pipeline_meteo", "extraire_meteo", "scheduled__2026-12-05", 4


def test_ligne_alerte_contient_tout_ce_qu_il_faut():
    ligne = ligne_alerte({"ti": FakeTI(), "exception": RuntimeError("réseau coupé")}, datetime(2026, 12, 6, 0, 3, tzinfo=timezone.utc))
    for attendu in ("2026-12-06T00:03:00+00:00", "dag=pipeline_meteo", "tache=extraire_meteo",
                    "run=scheduled__2026-12-05", "essai=4", "RuntimeError: réseau coupé"):
        assert attendu in ligne


def test_le_callback_ecrit_dans_alertes_log_et_ne_casse_jamais(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    ecrire_alerte({"ti": FakeTI(), "exception": ValueError("x")})
    ecrire_alerte({})                                      # contexte vide : aucune exception
    assert len((tmp_path / "alertes.log").read_text().splitlines()) == 2
