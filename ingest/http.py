"""Appels HTTP robustes : timeout, retry avec backoff exponentiel et jitter, respect de Retry-After.

Règle : on ne réessaie QUE les erreurs transitoires (réseau, 429, 5xx).
Un 4xx autre que 429 (401, 403, 404, 422...) est une erreur de notre côté : réessayer ne changera rien.
"""
import logging
import random
import time

import requests

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class PermanentError(Exception):
    """Erreur qu'il ne sert à rien de réessayer (4xx hors 429)."""


def get_with_retry(session: requests.Session, url: str, *, params=None, headers=None,
                   timeout: float = 10, max_attempts: int = 5, base_delay: float = 1.0,
                   max_delay: float = 60.0) -> requests.Response:
    """GET avec retry. Lève PermanentError sur un 4xx définitif, ou la dernière erreur après max_attempts."""
    attempt = 0
    while True:
        attempt += 1
        try:
            resp = session.get(url, params=params, headers=headers, timeout=timeout)
        except (requests.ConnectionError, requests.Timeout) as exc:
            if attempt >= max_attempts:
                raise
            delay = _backoff(attempt, base_delay, max_delay)
            log.warning("réseau: %s — tentative %d/%d, attente %.1fs", exc, attempt, max_attempts, delay)
            time.sleep(delay)
            continue

        if resp.status_code < 400:
            return resp

        if resp.status_code in RETRYABLE_STATUS:
            if attempt >= max_attempts:
                resp.raise_for_status()
            delay = _retry_after(resp) or _backoff(attempt, base_delay, max_delay)
            log.warning("HTTP %d sur %s — tentative %d/%d, attente %.1fs",
                        resp.status_code, url, attempt, max_attempts, delay)
            time.sleep(delay)
            continue

        # 4xx définitif : on arrête tout de suite, avec le message de l'API pour comprendre
        raise PermanentError(f"HTTP {resp.status_code} sur {url}: {resp.text[:200]}")


def _backoff(attempt: int, base: float, cap: float) -> float:
    """1s, 2s, 4s, 8s... plafonné, plus un jitter pour ne pas réessayer tous en même temps."""
    return min(cap, base * 2 ** (attempt - 1)) + random.uniform(0, 0.5)


def _retry_after(resp: requests.Response):
    """Si l'API dit combien de temps attendre (429), on l'écoute."""
    value = resp.headers.get("Retry-After")
    if value and value.isdigit():
        return float(value)
    return None
