"""Rapport de qualité d'une source : volume, rejets et taux de rejet par raison, par run.

Lancer :  python -m ingest.quality_report meteo
"""
import sys

from ingest.db import connect

SQL = """
WITH ins AS (
    SELECT run_id, COUNT(*) AS inseres FROM {t}_raw GROUP BY run_id
), rej AS (
    SELECT run_id, COUNT(*) AS rejetes FROM {t}_rejects GROUP BY run_id
), runs AS (
    SELECT run_id FROM ins UNION SELECT run_id FROM rej
)
SELECT r.run_id,
       NVL(i.inseres, 0)                                   AS inseres,
       NVL(j.rejetes, 0)                                   AS rejetes,
       ROUND(100 * NVL(j.rejetes, 0) / NULLIF(NVL(i.inseres, 0) + NVL(j.rejetes, 0), 0), 1) AS taux_rejet_pct
FROM runs r
LEFT JOIN ins i ON i.run_id = r.run_id
LEFT JOIN rej j ON j.run_id = r.run_id
ORDER BY r.run_id DESC
FETCH FIRST 10 ROWS ONLY
"""

SQL_REASONS = """
SELECT REGEXP_SUBSTR(reason, '^[^:]+') AS champ, COUNT(*) AS n
FROM {t}_rejects
GROUP BY REGEXP_SUBSTR(reason, '^[^:]+')
ORDER BY n DESC
"""


def run(source: str):
    with connect() as conn, conn.cursor() as cur:
        print(f"--- {source} : derniers runs")
        cur.execute(SQL.format(t=source))
        print(f"{'run_id':<28}{'insérés':>10}{'rejetés':>10}{'taux %':>8}")
        for run_id, ins, rej, taux in cur:
            print(f"{run_id:<28}{ins:>10}{rej:>10}{taux if taux is not None else 0:>8}")
        print(f"--- {source} : rejets par champ fautif")
        cur.execute(SQL_REASONS.format(t=source))
        for champ, n in cur:
            print(f"{champ:<40}{n:>6}")


if __name__ == "__main__":
    run(sys.argv[1] if len(sys.argv) > 1 else "meteo")
