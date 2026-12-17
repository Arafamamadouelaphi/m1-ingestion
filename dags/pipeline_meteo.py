"""pipeline_meteo — le pipeline des TP 1 à 3, orchestré par Airflow (TP 4).

Chaque jour à 00:00 UTC, pour l'intervalle de la veille [J, J+1[ :

    oracle_disponible -> lieux -> extraire_meteo (x lieux) -> valider (x lieux) ---> charger_staging
                  -> extraire_commandes -------------> valider_commandes --/
    charger_staging -> y_a_t_il_des_donnees ? -> transformer_integration -> construire_mart -> rapport
                                             -> rien_a_charger -------------------------------> rapport

Ce fichier dit QUAND et DANS QUEL ORDRE. Le QUOI (API, PostgreSQL, validation, INSERT, SQL) est dans
ingest/ et transform/. Chaque tâche importe une fonction et l'appelle avec data_interval_start / end.
XCom ne transporte que des chemins et des compteurs.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from ingest.alertes import ecrire_alerte  # module léger : pas d'accès réseau ni base à l'import


def verifier_panne_simulee():
    """Pour s'entraîner à la reprise : Variable simulate_failure=true fait échouer les extractions."""
    if Variable.get("simulate_failure", default="false").lower() == "true":
        raise RuntimeError("Panne simulée (Variable simulate_failure=true)")


default_args = {
    "owner": "m1",
    "retries": 3,                                  # 3 essais couvrent une coupure de quelques minutes
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,             # ~30 s, 60 s, 120 s
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),    # au-delà, la tâche est bloquée : on la tue
    "on_failure_callback": ecrire_alerte,          # dans default_args : appelé pour CHAQUE tâche
}


@dag(
    dag_id="pipeline_meteo",
    description="Open-Meteo + PostgreSQL -> staging -> integration -> mart, une fois par jour",
    # Airflow 3 : "@daily" seul donne un intervalle VIDE (start = end = l'heure du run).
    # CronDataIntervalTimetable donne un vrai jour [J 00:00, J+1 00:00[ : c'est ce que lisent nos tâches,
    # pour le run planifié, le run manuel (la veille complète) et le backfill.
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),   # fixe, en UTC
    catchup=False,                                          # le passé se rattrape par backfill explicite
    max_active_runs=1,                                      # deux runs ne chargent jamais en même temps
    dagrun_timeout=timedelta(hours=1),
    default_args=default_args,
    tags=["m1", "tp4"],
)
def pipeline_meteo():

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        from ingest.db import connect
        try:
            with connect() as conn, conn.cursor() as cur:
                cur.execute("SELECT 1 FROM dual")
            return True
        except Exception as exc:  # noqa: BLE001 — base absente = on réessaie plus tard
            print(f"Oracle ne répond pas encore : {exc}")
            return False

    @task
    def lieux() -> list[dict]:
        config = Variable.get("meteo_config", deserialize_json=True)
        return [{"nom": n, "latitude": lat, "longitude": lon} for n, (lat, lon) in config["lieux"].items()]

    @task
    def extraire_meteo(lieu: dict, data_interval_start=None, data_interval_end=None) -> dict:
        from ingest.orchestrable import extraire_meteo as extraire
        verifier_panne_simulee()
        return extraire(lieu, data_interval_start, data_interval_end)

    @task
    def extraire_commandes(data_interval_start=None, data_interval_end=None) -> dict:
        from ingest.orchestrable import extraire_commandes as extraire, source_desactivee
        verifier_panne_simulee()
        if not Variable.get("meteo_config", deserialize_json=True).get("commandes", False):
            return source_desactivee("commandes", data_interval_start, data_interval_end)
        return extraire(data_interval_start, data_interval_end)

    @task
    def valider(extrait: dict) -> dict:
        from ingest.orchestrable import valider as valider_fichier
        return valider_fichier(extrait)

    @task
    def charger_staging(valides_meteo: list[dict], valide_commandes: dict, run_id=None) -> dict:
        from ingest.db import connect
        from ingest.orchestrable import charger_staging as charger
        with connect() as conn:
            return charger([*valides_meteo, valide_commandes], run_id, conn)

    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        return "transformer_integration" if total["inseres"] > 0 else "rien_a_charger"

    @task
    def transformer_integration(data_interval_start=None, data_interval_end=None) -> int:
        from transform.orchestrable import integration
        return integration(data_interval_start, data_interval_end)

    @task
    def construire_mart(data_interval_start=None, data_interval_end=None) -> int:
        from transform.orchestrable import mart
        return mart(data_interval_start, data_interval_end)

    rien_a_charger = EmptyOperator(task_id="rien_a_charger")

    @task(trigger_rule="none_failed_min_one_success")       # jonction après le branchement
    def rapport(total: dict, data_interval_start=None, data_interval_end=None) -> dict:
        from transform.orchestrable import rapport as compter
        return compter(data_interval_start, data_interval_end, staging=total)

    # ------------------------------------------------------------------ le graphe
    ok = oracle_disponible()
    bruts_meteo = extraire_meteo.expand(lieu=lieux())
    brut_commandes = extraire_commandes()
    valides_meteo = valider.expand(extrait=bruts_meteo)
    valide_commandes = valider.override(task_id="valider_commandes")(brut_commandes)
    total = charger_staging(valides_meteo, valide_commandes)
    choix = y_a_t_il_des_donnees(total)
    integ = transformer_integration()
    fin = rapport(total)

    ok >> [bruts_meteo, brut_commandes]
    choix >> [integ, rien_a_charger]
    integ >> construire_mart() >> fin
    rien_a_charger >> fin


pipeline_meteo()
