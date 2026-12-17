"""Extraction PostgreSQL (table shop.public.commandes), version orchestrable.

- fetch_between(conn, start, end) : les lignes modifiées dans [start, end[. C'est ce que le DAG
  et le backfill appellent, avec data_interval_start / data_interval_end.
- fetch_since(conn, watermark)     : l'ancien mode « depuis le dernier checkpoint » (séance 2),
  gardé pour un lancement à la main.

La connexion vient de la variable d'environnement PG_DSN, jamais du code.
"""
import os

from ingest.intervalle import verifier_intervalle

SOURCE = "pg_shop"
ENDPOINT = "shop.public.commandes"

SQL_ENTRE = """
SELECT * FROM commandes
WHERE updated_at >= %(start)s AND updated_at < %(end)s
ORDER BY updated_at, id
"""

SQL_DEPUIS = """
SELECT * FROM commandes
WHERE updated_at > %(watermark)s
ORDER BY updated_at, id
"""


def connect_pg():
    import psycopg  # import ici : le module reste importable sans le pilote (tests, parse du DAG)
    return psycopg.connect(os.environ["PG_DSN"])


def fetch_between(conn, start, end) -> list[dict]:
    """Les versions de commandes dont updated_at est dans [start, end[."""
    start, end = verifier_intervalle(start, end)
    return _lire(conn, SQL_ENTRE, {"start": start, "end": end})


def fetch_since(conn, watermark) -> list[dict]:
    """Mode watermark de la séance 2 : tout ce qui a bougé depuis le dernier checkpoint."""
    return _lire(conn, SQL_DEPUIS, {"watermark": watermark})


def _lire(conn, sql: str, params: dict) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        colonnes = [d[0] for d in cur.description]
        lignes = [dict(zip(colonnes, row)) for row in cur.fetchall()]
    for ligne in lignes:
        ligne["external_id"] = str(ligne["id"])
    return lignes
