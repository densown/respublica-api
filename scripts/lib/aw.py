"""Abrufe bei abgeordnetenwatch.de: wann und wie oft bei Drosselung wiederholt wird.

abgeordnetenwatch antwortet auf zu dichte Anfragen mit 429, etwa wenn ein
Abruf direkt auf den vorigen folgt oder zwei Laeufe gleichzeitig abfragen
(fetch_abstimmungen.py ab 06:10 und fetch_votes.py ab 06:12). Ein spaeterer
Versuch klappt in der Regel. Gilt fuer fetch_abstimmungen.py, fetch_votes.py
und fetch_abgeordnete.py.

Seit Dezember 2026 haelt das Limit nach vielen dichten Abrufen laenger an:
fetch_abstimmungen.py bekam nach rund 100 Abrufen am Stueck jeden Morgen 429,
und fetch_votes.py danach bei 6783 ebenfalls, trotz fuenf Versuchen in 45 s.
Darum ein Mindestabstand zwischen zwei Abrufen und ein Versuch mehr bei 429.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from typing import Any

# Eine Kennung fuer alle Abrufe bei abgeordnetenwatch, mit Kontaktadresse:
# so kann die Quelle uns zuordnen, freischalten oder anschreiben.
USER_AGENT = "ResPublicaBot/1.0 (+https://respublica.media; redaktion@respublica.media)"

# www.abgeordnetenwatch.de/api/v2 leitet seit Dezember 2026 per 307 hierhin um.
# Direkt abfragen spart je Abruf eine Anfrage.
API_BASE = "https://api.abgeordnetenwatch.de/api/v2"

# Sechs Versuche: Pausen 3, 6, 12, 24, 48 s, zusammen gut anderthalb Minuten
VERSUCHE = 6
MAX_WARTEN = 60
# Mindestabstand zwischen zwei Abrufen in Sekunden
ABSTAND_SEK = 1.5

_letzter_abruf = 0.0


def abstand_halten() -> None:
    """Wartet, bis seit dem letzten Abruf ABSTAND_SEK vergangen sind."""
    global _letzter_abruf
    rest = _letzter_abruf + ABSTAND_SEK - time.monotonic()
    if rest > 0:
        time.sleep(rest)
    _letzter_abruf = time.monotonic()


def wiederholen_bei(status: int) -> bool:
    """429 und 5xx gehen voruebergehend vorbei, alles andere nicht."""
    return status == 429 or status >= 500


def wartezeit(retry_after: str | None, versuch: int) -> float:
    """Sekunden bis zum naechsten Versuch: Retry-After der Quelle, sonst 3, 6, 12, 24, 48."""
    if retry_after and str(retry_after).strip().isdigit():
        return min(int(str(retry_after).strip()), MAX_WARTEN)
    return min(3 * 2**versuch, MAX_WARTEN)


def json_abrufen(url: str, user_agent: str, timeout: int = 120, versuche: int = VERSUCHE) -> dict[str, Any]:
    """GET per urllib mit Wiederholung bei 429 und 5xx; danach die letzte HTTPError."""
    for versuch in range(versuche):
        abstand_halten()
        req = urllib.request.Request(
            url,
            headers={"User-Agent": user_agent, "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if versuch == versuche - 1 or not wiederholen_bei(e.code):
                raise
            time.sleep(wartezeit(e.headers.get("Retry-After") if e.headers else None, versuch))
    raise AssertionError("nicht erreichbar")
