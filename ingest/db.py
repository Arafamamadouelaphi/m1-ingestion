"""Connexion Oracle et checkpoints. Les identifiants viennent de .env, jamais du code."""
import os

import oracledb
from dotenv import load_dotenv

load_dotenv()


def connect() -> oracledb.Connection:
    return oracledb.connect(
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        dsn=os.environ["DB_DSN"],
    )


def get_checkpoint(conn, connector: str):
    """Renvoie la dernière valeur de curseur enregistrée pour ce connecteur, ou None."""
    with conn.cursor() as cur:
        cur.execute("SELECT cursor_value FROM checkpoints WHERE connector = :1", [connector])
        row = cur.fetchone()
    return row[0] if row else None


def set_checkpoint(conn, connector: str, value: str):
    """Écrit ou met à jour le checkpoint. À appeler APRÈS le commit des données qu'il représente."""
    with conn.cursor() as cur:
        cur.execute(
            """
            MERGE INTO checkpoints c
            USING (SELECT :1 AS connector, :2 AS cursor_value FROM dual) s
            ON (c.connector = s.connector)
            WHEN MATCHED THEN UPDATE SET c.cursor_value = s.cursor_value, c.updated_at = SYSTIMESTAMP
            WHEN NOT MATCHED THEN INSERT (connector, cursor_value) VALUES (s.connector, s.cursor_value)
            """,
            [connector, value],
        )
    conn.commit()
