"""Le DAG se charge sans erreur et a la forme attendue. Ignoré si Airflow n'est pas installé."""
import os
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_le_dag_se_charge_et_a_toutes_ses_etapes():
    from airflow.models import DagBag
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert bag.import_errors == {}
    dag = bag.get_dag("pipeline_meteo")
    attendues = {"oracle_disponible", "lieux", "extraire_meteo", "extraire_commandes", "valider",
                 "valider_commandes", "charger_staging", "y_a_t_il_des_donnees", "transformer_integration",
                 "construire_mart", "rien_a_charger", "rapport"}
    assert attendues <= set(dag.task_ids)
    assert dag.max_active_runs == 1 and dag.catchup is False
    t = dag.get_task("extraire_meteo")
    assert t.retries == 3 and t.retry_exponential_backoff and t.on_failure_callback
    assert dag.get_task("rapport").trigger_rule == "none_failed_min_one_success"
    assert dag.get_task("oracle_disponible").mode == "reschedule"


def test_un_run_manuel_couvre_la_veille_entiere():
    """Le piège d'Airflow 3 : avec "@daily" seul, start == end et nos tâches refusent l'intervalle."""
    import pendulum
    from airflow.models import DagBag
    dag = DagBag(dag_folder=str(DAGS), include_examples=False).get_dag("pipeline_meteo")
    intervalle = dag.timetable.infer_manual_data_interval(run_after=pendulum.datetime(2026, 12, 17, 14, 59, tz="UTC"))
    assert intervalle.start == pendulum.datetime(2026, 12, 16, tz="UTC")
    assert intervalle.end == pendulum.datetime(2026, 12, 17, tz="UTC")
