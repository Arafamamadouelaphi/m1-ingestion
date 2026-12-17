"""Insertion en staging : une ligne par objet, hash du contenu, doublons attrapés."""
import hashlib
import json

import oracledb


def canonical(obj: dict) -> tuple[str, str]:
    """Forme canonique (clés triées) et empreinte SHA-256 de l'objet."""
    raw = json.dumps(obj, sort_keys=True, default=str)
    return raw, hashlib.sha256(raw.encode()).hexdigest()


def store_items(conn, table: str, source: str, endpoint: str, items: list[dict],
                id_field: str, run_id: str) -> tuple[int, int]:
    """Insère chaque objet dans <table>. Renvoie (insérés, doublons). Un seul commit à la fin."""
    inserted = duplicates = 0
    sql = (f"INSERT INTO {table} (source, endpoint, external_id, run_id, payload, payload_hash) "
           "VALUES (:1, :2, :3, :4, :5, :6)")
    with conn.cursor() as cur:
        for item in items:
            raw, h = canonical(item)
            try:
                cur.execute(sql, [source, endpoint, str(item[id_field]), run_id, raw, h])
                inserted += 1
            except oracledb.IntegrityError as exc:
                if "ORA-00001" in str(exc):
                    duplicates += 1
                else:
                    raise
    conn.commit()
    return inserted, duplicates
