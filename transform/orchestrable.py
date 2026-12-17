"""Transformations et rapport, pilotés par l'intervalle logique. Aucune dépendance à Airflow.

Réutilise transform/run.py (connect_as) : integration et mart se connectent chacun avec leur schéma.
"""
import logging
from pathlib import Path

from ingest.intervalle import verifier_intervalle

log = logging.getLogger("transform")
ICI = Path(__file__).parent


def executer_sql(schema: str, fichier: str, start, end, connect=None) -> int:
    """Exécute un fichier SQL avec :debut / :fin, commit, renvoie le nombre de lignes touchées."""
    from transform.run import connect_as  # import ici : run.py importe oracledb
    debut, fin = verifier_intervalle(start, end)
    sql = (ICI / fichier).read_text(encoding="utf-8").strip().rstrip(";")
    with (connect or connect_as)(schema) as conn, conn.cursor() as cur:
        cur.execute(sql, {"debut": debut, "fin": fin})
        n = cur.rowcount
        conn.commit()
    log.info("%s <- %s [%s, %s[ : %d ligne(s) insérée(s) ou mise(s) à jour", schema, fichier, debut, fin, n)
    return n


def integration(start, end, connect=None) -> int:
    return executer_sql("integration", "integration_meteo_intervalle.sql", start, end, connect)


def mart(start, end, connect=None) -> int:
    return executer_sql("mart", "mart_temperature_intervalle.sql", start, end, connect)


SQL_RAPPORT = """
SELECT (SELECT COUNT(*) FROM integration.meteo
         WHERE observed_at >= FROM_TZ(CAST(:debut AS TIMESTAMP), 'UTC')
           AND observed_at <  FROM_TZ(CAST(:fin   AS TIMESTAMP), 'UTC')) AS integration_jour,
       (SELECT COUNT(*) FROM integration.meteo) AS integration_total,
       (SELECT COUNT(*) FROM temperature_jour
         WHERE jour >= TRUNC(CAST(:debut AS DATE)) AND jour < TRUNC(CAST(:fin AS DATE))) AS mart_jour,
       (SELECT COUNT(*) FROM temperature_jour) AS mart_total
FROM dual
"""


def rapport(start, end, staging: dict | None = None, connect=None) -> dict:
    """Compteurs du run : ce qui a été chargé en staging et ce qui est présent en aval pour ce jour."""
    from transform.run import connect_as
    debut, fin = verifier_intervalle(start, end)
    with (connect or connect_as)("mart") as conn, conn.cursor() as cur:
        cur.execute(SQL_RAPPORT, {"debut": debut, "fin": fin})
        cols = [d[0].lower() for d in cur.description]
        compteurs = dict(zip(cols, cur.fetchone()))
    compteurs = {"jour": str(debut.date()), **(staging or {}), **compteurs}
    log.info("RAPPORT %s", compteurs)
    return compteurs
