"""Callback d'échec : une ligne par tâche échouée pour de bon, dans DATA_DIR/alertes.log.

Branché dans default_args (on_failure_callback) : il est donc appelé pour chaque tâche,
seulement quand elle a épuisé ses retries.
Un callback ne doit jamais lever d'exception : sinon l'alerte est perdue sans bruit.
"""
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("alertes")


def ligne_alerte(context: dict, maintenant: datetime) -> str:
    ti = context.get("ti") or context.get("task_instance")
    exc = context.get("exception")
    exception = f"{type(exc).__name__}: {exc}" if exc else "inconnue"
    return " | ".join([
        maintenant.isoformat(timespec="seconds"),
        f"dag={getattr(ti, 'dag_id', '?')}",
        f"tache={getattr(ti, 'task_id', '?')}",
        f"run={getattr(ti, 'run_id', '?')}",
        f"essai={getattr(ti, 'try_number', '?')}",
        f"exception={exception}".replace("\n", " ")[:500],
    ])


def ecrire_alerte(context: dict) -> None:
    try:
        # L'horodatage de l'ALERTE est l'heure réelle : ici now() est voulu (ce n'est pas une donnée métier).
        ligne = ligne_alerte(context, datetime.now(timezone.utc))
        chemin = Path(os.environ.get("DATA_DIR", "/opt/airflow/data")) / "alertes.log"
        chemin.parent.mkdir(parents=True, exist_ok=True)
        with chemin.open("a", encoding="utf-8") as f:
            f.write(ligne + "\n")
        log.error("ALERTE écrite : %s", ligne)
    except Exception:  # noqa: BLE001 — un callback ne doit jamais casser
        log.exception("Impossible d'écrire l'alerte")
