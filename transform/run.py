"""Exécute un fichier SQL de transformation avec la connexion du bon schéma, et dit ce qu'il a fait.

Lancer :  python -m transform.run integration transform/integration_meteo.sql
          python -m transform.run mart        transform/mart_temperature_jour.sql

Les identifiants viennent de .env : INTEGRATION_PASSWORD, MART_PASSWORD, DB_DSN.
"""
import os
import sys
from pathlib import Path

import oracledb
from dotenv import load_dotenv

load_dotenv()


def connect_as(schema: str) -> oracledb.Connection:
    return oracledb.connect(user=schema, password=os.environ[f"{schema.upper()}_PASSWORD"], dsn=os.environ["DB_DSN"])


def run(schema: str, sql_path: str):
    sql = Path(sql_path).read_text(encoding="utf-8").strip().rstrip(";")
    with connect_as(schema) as conn, conn.cursor() as cur:
        cur.execute(sql)
        n = cur.rowcount
        conn.commit()
    print(f"{schema} <- {Path(sql_path).name} : {n} ligne(s) insérée(s) ou mise(s) à jour")


if __name__ == "__main__":
    run(sys.argv[1], sys.argv[2])
