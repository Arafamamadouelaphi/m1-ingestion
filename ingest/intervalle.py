"""L'intervalle logique : la seule source de « quel jour on traite ».

Règle du TP 4 : une fonction reçoit son intervalle [start, end[ en paramètre.
Elle ne calcule jamais la date elle-même (pas de now(), pas de today()).
"""
from datetime import datetime, timezone


def verifier_intervalle(start, end):
    """Vérifie l'intervalle et le renvoie en UTC sans fuseau (ce qu'attendent Oracle et PostgreSQL)."""
    if start is None or end is None:
        raise ValueError("Intervalle logique absent : start et end sont obligatoires")
    start, end = utc_naif(start), utc_naif(end)
    if start >= end:
        raise ValueError(f"Intervalle vide ou inversé : {start} >= {end}")
    return start, end


def utc_naif(d: datetime) -> datetime:
    """Convertit en UTC puis retire le fuseau. Accepte aussi les dates pendulum d'Airflow."""
    if not isinstance(d, datetime):
        raise TypeError(f"datetime attendu, reçu {type(d).__name__}")
    if d.tzinfo is not None:
        d = d.astimezone(timezone.utc)
    return datetime(d.year, d.month, d.day, d.hour, d.minute, d.second, d.microsecond)
