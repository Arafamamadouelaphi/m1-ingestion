"""Early transformation : valider le schéma et normaliser le structurel, à l'entrée du staging.

Ce qu'on corrige ici : types, dates (en UTC), bornes physiques, champs obligatoires.
Ce qu'on ne fait PAS ici : la moindre règle métier (agrégats, jointures, « une température
est-elle anormale pour la saison »). Ça, c'est l'aval.

Un objet invalide ne bloque pas le flux : il part dans la dead-letter queue avec la raison.
"""
from datetime import datetime, timezone

from pydantic import BaseModel, Field, ValidationError, field_validator


class Current(BaseModel):
    time: datetime
    temperature_2m: float = Field(ge=-60, le=60)      # bornes physiques, pas métier
    wind_speed_10m: float = Field(ge=0, le=400)

    @field_validator("time")
    @classmethod
    def en_utc(cls, v: datetime) -> datetime:
        """Open-Meteo renvoie une heure sans fuseau : on fixe UTC, explicitement, une fois pour toutes."""
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)


class MeteoObservation(BaseModel):
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    current: Current


def reason_of(exc: ValidationError) -> str:
    """Une raison courte et lisible, une par erreur, séparées par ' | '."""
    parts = []
    for err in exc.errors():
        loc = ".".join(str(x) for x in err["loc"]) or "<racine>"
        parts.append(f"{loc}: {err['msg']}")
    return " | ".join(parts)[:500]


def split_valid(items: list[dict]) -> tuple[list[dict], list[tuple[dict, str]]]:
    """Sépare les objets valides (normalisés) des rejets (objet d'origine, raison)."""
    valid, rejects = [], []
    for item in items:
        try:
            obs = MeteoObservation.model_validate(item)
        except ValidationError as exc:
            rejects.append((item, reason_of(exc)))
            continue
        # on garde l'objet d'origine (le brut) : la normalisation n'a servi qu'à vérifier
        valid.append(item)
    return valid, rejects
