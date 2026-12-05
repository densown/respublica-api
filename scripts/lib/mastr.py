"""Leser fuer den Gesamtdatenexport des Marktstammdatenregisters (MaStR).

Der Export ist ein ZIP mit rund 450 XML-Dateien (entpackt ueber 60 GB),
UTF-16 mit BOM. Nie entpacken: jede Datei wird direkt aus dem ZIP mit
``iterparse`` gelesen, jede Einheit nach dem Lesen verworfen. So reichen
wenige MB Arbeitsspeicher, alle Solardateien dauern einige Minuten.

Gelesen werden (Feldnamen wie im Export, geprueft 02.12.2026):

- ``EinheitenSolar_*.xml`` (Element ``EinheitSolar``)
- ``EinheitenWind.xml`` (``EinheitWind``)
- ``EinheitenStromSpeicher_*.xml`` (``EinheitStromSpeicher``)

Je Einheit: ``Gemeindeschluessel`` (8 Stellen), ``Bruttoleistung`` (kW,
Punkt als Dezimaltrenner), ``Inbetriebnahmedatum``, ``EinheitBetriebsstatus``
(35 in Betrieb, 31 in Planung, 37 voruebergehend, 38 endgueltig stillgelegt),
``DatumEndgueltigeStilllegung``, ``EinheitSystemstatus`` (472 aktiviert,
473 deaktiviert, 572 geloescht), bei Solar ``ArtDerSolaranlage`` (852
Freiflaeche, 853 Gebaeude, 2961 steckerfertig, 2484 sonstige).

Leistung am Jahresende Y: alle Einheiten mit Inbetriebnahme bis 31.12.Y und
ohne endgueltige Stilllegung bis dahin. Voruebergehend stillgelegte zaehlen
mit (die Anlage steht noch). In Planung zaehlt nie.
"""
from __future__ import annotations

import re
import zipfile
from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from typing import IO
from xml.etree.ElementTree import iterparse

EXPORT_RE = re.compile(r"https://download\.marktstammdatenregister\.de/Gesamtdatenexport_(\d{8})_[\d.]+\.zip")

ARTEN = {
    "solar": (re.compile(r"^EinheitenSolar(_\d+)?\.xml$"), "EinheitSolar"),
    "wind": (re.compile(r"^EinheitenWind(_\d+)?\.xml$"), "EinheitWind"),
    "speicher": (re.compile(r"^EinheitenStromSpeicher(_\d+)?\.xml$"), "EinheitStromSpeicher"),
}

IN_PLANUNG = "31"
STILLGELEGT = "38"
SYSTEM_AUS = {"473", "572"}
STECKERFERTIG = "2961"

KENNZAHLEN = ("solar_mw", "solar_w_je_ew", "wind_mw", "speicher_mw", "balkonkraftwerke")


@dataclass(frozen=True)
class Einheit:
    art: str              # solar, wind, speicher
    ags: str
    kw: float
    in_betrieb: date
    still: date | None    # endgueltig stillgelegt am
    stecker: bool = False


@dataclass(frozen=True)
class Ergebnis:
    ags: str
    kennzahl: str
    zeitpunkt: date
    wert: float | None


def neueste_adresse(seite: str) -> str | None:
    """Download-Adresse des juengsten Gesamtexports aus der Seite Datendownload."""
    treffer = {m.group(0): m.group(1) for m in EXPORT_RE.finditer(seite)}
    return max(treffer, key=treffer.__getitem__) if treffer else None


def _datum(s: str | None) -> date | None:
    if not s:
        return None
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})", s.strip())
    return date(int(m.group(1)), int(m.group(2)), int(m.group(3))) if m else None


def _zahl(s: str | None) -> float | None:
    try:
        return float((s or "").strip())
    except ValueError:
        return None


def einheit_aus(art: str, felder: dict[str, str], land: str) -> Einheit | None:
    """Eine Einheit aus den Feldern, oder None, wenn sie nicht zaehlt."""
    ags = (felder.get("Gemeindeschluessel") or "").strip()
    if len(ags) != 8 or not ags.startswith(land):
        return None
    if felder.get("EinheitSystemstatus") in SYSTEM_AUS or felder.get("EinheitBetriebsstatus") == IN_PLANUNG:
        return None
    start = _datum(felder.get("Inbetriebnahmedatum"))
    kw = _zahl(felder.get("Bruttoleistung"))
    if start is None or kw is None or kw <= 0:
        return None
    still = _datum(felder.get("DatumEndgueltigeStilllegung"))
    if felder.get("EinheitBetriebsstatus") == STILLGELEGT and still is None:
        return None  # stillgelegt ohne Datum: zu keinem Zeitpunkt sicher zuzuordnen
    return Einheit(art, ags, kw, start, still, felder.get("ArtDerSolaranlage") == STECKERFERTIG)


def lies_datei(datei: IO[bytes], art: str, land: str) -> Iterator[Einheit]:
    """Einheiten einer XML-Datei, gestreamt."""
    element = ARTEN[art][1]
    for _, el in iterparse(datei, events=("end",)):
        if el.tag != element:
            continue
        e = einheit_aus(art, {k.tag: (k.text or "") for k in el}, land)
        el.clear()
        if e:
            yield e


def lies_zip(pfad, land: str, arten: Iterable[str] = ("solar", "wind", "speicher"), *, melden=None) -> list[Einheit]:
    aus: list[Einheit] = []
    with zipfile.ZipFile(pfad) as z:
        for art in arten:
            muster = ARTEN[art][0]
            namen = sorted((n for n in z.namelist() if muster.match(n)), key=lambda n: int(re.sub(r"\D", "", n) or 0))
            if not namen:
                raise ValueError(f"keine Dateien fuer {art} im Export")
            for n in namen:
                with z.open(n) as f:
                    vorher = len(aus)
                    aus.extend(lies_datei(f, art, land))
                if melden:
                    melden(n, len(aus) - vorher)
    return aus


def rechne(einheiten: Iterable[Einheit], jahre: Iterable[int], gemeinden: dict[str, str],
           einwohner: dict[tuple[str, int], float] | None = None) -> list[Ergebnis]:
    """Leistung am 31.12. je Jahr fuer Gemeinden, Kreise und Land.

    ``gemeinden``: AGS -> Kreis-AGS der heutigen Gemeinden; Einheiten anderer
    Schluessel fallen weg. ``einwohner``: (AGS, Jahr) -> Einwohner fuer W je
    Einwohner, auch fuer Kreise und Land.
    """
    einheiten = [e for e in einheiten if e.ags in gemeinden]
    aus: list[Ergebnis] = []
    for jahr in jahre:
        stichtag = date(jahr, 12, 31)
        summe: dict[tuple[str, str], float] = defaultdict(float)
        for e in einheiten:
            if e.in_betrieb > stichtag or (e.still is not None and e.still <= stichtag):
                continue
            for ebene in (e.ags, gemeinden[e.ags], e.ags[:2]):
                summe[(ebene, e.art)] += e.kw
                if e.stecker:
                    summe[(ebene, "stecker")] += 1
        gebiete = set(gemeinden) | set(gemeinden.values()) | {a[:2] for a in gemeinden}
        for ags in sorted(gebiete):
            solar_kw = summe.get((ags, "solar"), 0.0)
            aus.append(Ergebnis(ags, "solar_mw", stichtag, round(solar_kw / 1000, 3)))
            aus.append(Ergebnis(ags, "wind_mw", stichtag, round(summe.get((ags, "wind"), 0.0) / 1000, 3)))
            aus.append(Ergebnis(ags, "speicher_mw", stichtag, round(summe.get((ags, "speicher"), 0.0) / 1000, 3)))
            aus.append(Ergebnis(ags, "balkonkraftwerke", stichtag, summe.get((ags, "stecker"), 0.0)))
            ew = (einwohner or {}).get((ags, jahr))
            if ew:
                aus.append(Ergebnis(ags, "solar_w_je_ew", stichtag, round(solar_kw * 1000 / ew, 1)))
    return aus


def pruefe(ergebnisse: list[Ergebnis], land: str, gemeinden: int) -> list[str]:
    maengel: list[str] = []
    if not ergebnisse:
        return ["MaStR: keine Werte"]
    juengst = max(e.zeitpunkt for e in ergebnisse)
    mit_solar = {e.ags for e in ergebnisse if e.kennzahl == "solar_mw" and e.zeitpunkt == juengst and len(e.ags) == 8 and (e.wert or 0) > 0}
    if len(mit_solar) < gemeinden * 0.9:
        maengel.append(f"MaStR: {juengst.year} nur {len(mit_solar)} von {gemeinden} Gemeinden mit Solarleistung")
    land_solar = next((e.wert for e in ergebnisse if e.ags == land and e.kennzahl == "solar_mw" and e.zeitpunkt == juengst), 0) or 0
    if land_solar <= 0:
        maengel.append("MaStR: Land ohne Solarleistung")
    vorjahr = next((e.wert for e in ergebnisse if e.ags == land and e.kennzahl == "solar_mw" and e.zeitpunkt.year == juengst.year - 1), None)
    if vorjahr and land_solar < vorjahr * 0.8:
        maengel.append(f"MaStR: Solarleistung des Landes faellt von {vorjahr} auf {land_solar} MW")
    return maengel


def zeilen_fuer_db(ergebnisse: Iterable[Ergebnis], quelle_id: int | None, jetzt) -> list[tuple]:
    return [(e.ags, e.kennzahl, e.zeitpunkt, e.wert, None, quelle_id, jetzt) for e in ergebnisse]
