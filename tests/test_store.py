"""Tests de la couche store sans base : on simule le curseur Oracle."""
import oracledb

from ingest.store import canonical, store_items


def test_canonical_ignore_l_ordre_des_cles():
    _, h1 = canonical({"a": 1, "b": {"c": 2}})
    _, h2 = canonical({"b": {"c": 2}, "a": 1})
    assert h1 == h2


class FakeCursor:
    def __init__(self, deja_vus):
        self.deja_vus = deja_vus
        self.inserts = []
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def execute(self, sql, params):
        payload_hash = params[5]
        if payload_hash in self.deja_vus:
            raise oracledb.IntegrityError("ORA-00001: unique constraint violated")
        self.deja_vus.add(payload_hash)
        self.inserts.append(params)


class FakeConn:
    def __init__(self): self.cur = FakeCursor(set()); self.commits = 0
    def cursor(self): return self.cur
    def commit(self): self.commits += 1


def test_store_compte_les_doublons_et_commit_une_fois():
    conn = FakeConn()
    items = [{"id": 1, "x": "a"}, {"id": 2, "x": "b"}]
    assert store_items(conn, "t", "src", "ep", items, "id", "run1") == (2, 0)
    assert store_items(conn, "t", "src", "ep", items, "id", "run2") == (0, 2)
    assert conn.commits == 2
