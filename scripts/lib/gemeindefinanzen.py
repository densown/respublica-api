"""Schulden der Gemeinden aus der Regionaldatenbank, Tabelle 71327-Z-05.

Die Tabelle "Schulden der Kern- und Extrahaushalte" reicht bis zur Gemeinde
(Jahre ab 2019, Euro, Stichtag 31.12.) und enthaelt in derselben Datei die
Bevoelkerung am 30.06. (FINBEV). Daraus rechnen wir je Einwohner:

- ``schulden_je_ew``: Schulden des Kernhaushalts beim nicht-oeffentlichen
  Bereich (SDKHGV1 mit SDSZG101), das ist die uebliche Vergleichsgroesse,
  ohne Schulden bei Land und Gemeinden untereinander.
- ``kassenkredite_je_ew``: Kassenkredite beim nicht-oeffentlichen
  (SDART10103) und oeffentlichen Bereich (SDART10202). "-" heisst laut
  Statistik "nichts vorhanden", also 0.

Besonderheiten der Z-Tabellen (Abruf 02.12.2026 geprueft):

- Eigene regionale Schluessel. Abruf mit ``regionalvariable=FAMTGEM`` und
  ``regionalkey=F10*``; mit ``10*`` meldet GENESIS "Tabelle zu gross".
- Die Datei enthaelt mehrere Ebenen (FGEMEIN, FAMTGEM, FKREISE, FDLAND).
  Wir nehmen nur FGEMEIN. ``F1004105180`` wird zu AGS ``10041518``
  (Zeichen 2 bis 6 plus 8 bis 10). Endet der Code auf 1, ist es die
  Verwaltung eines Kreises oder des Regionalverbands, keine Gemeinde.
- Kreis und Land rechnen wir selbst als Summe der Gemeinden geteilt durch
  deren Einwohner, nur wenn jede Gemeinde einen Wert hat. So zeigen alle
  Ebenen dieselbe Groesse: Kernhaushalte der Gemeinden, ohne Kreisumlage-
  Schulden des Kreises selbst.
"""
from __future__ import annotations

import csv
import io
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from typing import Any

from . import regionalstatistik as rs

TABELLE = "71327-Z-05"
STICHTAG = "12-31"
AB_JAHR = 2019
REGIONALVARIABLE = "FAMTGEM"

KENNZAHL_SCHULDEN = "schulden_je_ew"
KENNZAHL_KASSE = "kassenkredite_je_ew"

GEMEINDE_SCHLUESSEL = "FGEMEIN"
ZEILE_SCHULDEN = ("SDKHGV1", "SDSZG101")
ZEILEN_KASSE = (("SDKHGV1", "SDART10103"), ("SDKHGV1", "SDART10202"))
ZEILE_BEV = "FINBEV"


@dataclass(frozen=True)
class Roh:
    """Ein Wert einer Gemeinde aus Z-05, noch nicht je Einwohner."""
    ags: str
    jahr: date
    groesse: str          # "schulden", "kasse", "bev"
    wert: float | None
    status: str | None


@dataclass(frozen=True)
class Ergebnis:
    ags: str
    kennzahl: str
    zeitpunkt: date
    wert: float | None
    status: str | None


def anfrage(basis: str, *, land: str, bis_jahr: int | None = None) -> tuple[str, dict[str, Any]]:
    q: dict[str, Any] = {
        "name": TABELLE, "area": "all", "format": "ffcsv", "compress": "false", "language": "de",
        "startyear": AB_JAHR, "regionalvariable": REGIONALVARIABLE, "regionalkey": f"F{land}*",
    }
    if bis_jahr:
        q["endyear"] = bis_jahr
    return f"{basis.rstrip('/')}/data/tablefile", q


def ags_aus_schluessel(s: str) -> str | None:
    """``F1004105180`` -> ``10041518``. None fuer Kreisverwaltungen (Endziffer 1) und andere Formen."""
    s = (s or "").strip()
    if len(s) != 11 or not s.startswith("F") or not s[1:].isdigit() or s[-1] != "0":
        return None
    ags = s[1:6] + s[7:10]
    return None if ags.endswith("000") else ags


def lies(daten: bytes | str) -> list[Roh]:
    """Langes ffcsv von Z-05 in Rohwerte der Gemeinden."""
    rs.pruefe_antwort(daten)
    text = rs._text(daten)
    erste = text.split("\n", 1)[0]
    leser = csv.DictReader(io.StringIO(text), delimiter=rs._trenner(erste))
    felder = leser.fieldnames or []
    if "value" not in felder or "value_variable_code" not in felder:
        raise rs.FormatFehler(f"71327-Z-05: unerwartete Spalten {felder[:8]}")
    aus: list[Roh] = []
    for z in leser:
        merkmale = rs._merkmale(z, "variable_code", "variable_attribute_code")
        schluessel = next((v for k, v in merkmale if k == GEMEINDE_SCHLUESSEL), None)
        if schluessel is None:
            continue
        ags = ags_aus_schluessel(schluessel)
        zp = rs.zeitpunkt_aus(z.get("time", ""), STICHTAG)
        if not ags or not zp:
            continue
        code = z.get("value_variable_code", "").strip()
        attribute = {v for k, v in merkmale if k != GEMEINDE_SCHLUESSEL and v}
        if code == ZEILE_BEV:
            groesse = "bev"
        elif code == ZEILE_SCHULDEN[0] and ZEILE_SCHULDEN[1] in attribute:
            groesse = "schulden"
        elif any(code == c and a in attribute for c, a in ZEILEN_KASSE):
            groesse = "kasse"
        else:
            continue
        wert, status = rs._zahl(z.get("value", ""))
        aus.append(Roh(ags, date(zp.year, 12, 31), groesse, wert, status))
    return aus


def _je_gemeinde(roh: Iterable[Roh]) -> dict[tuple[str, date], dict[str, float | None]]:
    """(ags, jahr) -> {schulden, kasse, bev}. Kasse ist die Summe beider Zeilen; ist eine
    geheim oder ohne Angabe, ist die Summe unbekannt (None). "-" kommt schon als 0."""
    aus: dict[tuple[str, date], dict[str, float | None]] = defaultdict(dict)
    unbekannt: set[tuple[str, date]] = set()
    for r in roh:
        d = aus[(r.ags, r.jahr)]
        if r.groesse == "kasse":
            if r.wert is None:
                unbekannt.add((r.ags, r.jahr))
            d["kasse"] = (d.get("kasse") or 0.0) + (r.wert or 0.0)
        else:
            d[r.groesse] = r.wert
    for k in unbekannt:
        aus[k]["kasse"] = None
    return aus


def rechne(roh: Iterable[Roh], gemeinden: dict[str, str] | None = None) -> list[Ergebnis]:
    """Je Einwohner fuer Gemeinden, dazu Kreis und Land als Summe der Gemeinden.

    ``gemeinden``: AGS -> Kreis-AGS der heutigen Gemeinden (aus ``regionen``).
    Ohne Angabe gelten alle Gemeinden der Datei, der Kreis sind die ersten 5 Stellen.
    """
    je = _je_gemeinde(roh)
    if gemeinden is None:
        gemeinden = {ags: ags[:5] for ags, _ in je}
    aus: list[Ergebnis] = []
    jahre = sorted({j for _, j in je})
    for jahr in jahre:
        summen: dict[str, dict[str, float]] = defaultdict(lambda: {"schulden": 0.0, "kasse": 0.0, "bev": 0.0, "n_s": 0.0, "n_k": 0.0})
        for ags, kreis in gemeinden.items():
            d = je.get((ags, jahr))
            if d is None:
                continue
            bev = d.get("bev")
            for kz, feld in ((KENNZAHL_SCHULDEN, "schulden"), (KENNZAHL_KASSE, "kasse")):
                v = d.get(feld)
                if bev and v is not None:
                    aus.append(Ergebnis(ags, kz, jahr, round(v / bev, 2), None))
                    for ebene in (kreis, ags[:2]):
                        summen[ebene][feld] += v
                        summen[ebene]["n_s" if feld == "schulden" else "n_k"] += 1
                elif feld in d:
                    aus.append(Ergebnis(ags, kz, jahr, None, "k"))
            if bev:
                for ebene in (kreis, ags[:2]):
                    summen[ebene]["bev"] += bev
        anzahl: dict[str, int] = defaultdict(int)
        for ags, kreis in gemeinden.items():
            anzahl[kreis] += 1
            anzahl[ags[:2]] += 1
        for ebene, s in summen.items():
            if not s["bev"]:
                continue
            if s["n_s"] == anzahl[ebene]:
                aus.append(Ergebnis(ebene, KENNZAHL_SCHULDEN, jahr, round(s["schulden"] / s["bev"], 2), None))
            if s["n_k"] == anzahl[ebene]:
                aus.append(Ergebnis(ebene, KENNZAHL_KASSE, jahr, round(s["kasse"] / s["bev"], 2), None))
    return aus


def pruefe(ergebnisse: list[Ergebnis], erwartet_gemeinden: int | None) -> list[str]:
    maengel: list[str] = []
    schulden = [e for e in ergebnisse if e.kennzahl == KENNZAHL_SCHULDEN and len(e.ags) == 8]
    if not schulden:
        return ["71327-Z-05: keine Schulden je Einwohner fuer Gemeinden"]
    juengst = max(e.zeitpunkt for e in schulden)
    mit = {e.ags for e in schulden if e.zeitpunkt == juengst and e.wert is not None}
    if erwartet_gemeinden and len(mit) < erwartet_gemeinden * 0.9:
        maengel.append(f"71327-Z-05: {juengst.year} nur {len(mit)} von {erwartet_gemeinden} Gemeinden mit Schulden")
    negativ = [e for e in ergebnisse if e.wert is not None and e.wert < 0]
    if negativ:
        maengel.append(f"71327-Z-05: {len(negativ)} negative Werte")
    # Plausibel: unter 50.000 EUR je Einwohner (Ausreisser deuten auf falsche Einheit oder Zeile)
    hoch = [e for e in ergebnisse if e.wert is not None and e.wert > 50000]
    if hoch:
        maengel.append(f"71327-Z-05: {len(hoch)} Werte ueber 50.000 EUR je Einwohner, z. B. {hoch[0]}")
    return maengel


def zeilen_fuer_db(ergebnisse: Iterable[Ergebnis], quelle_id: int | None, jetzt: Any) -> list[tuple]:
    return [(e.ags, e.kennzahl, e.zeitpunkt, e.wert, e.status, quelle_id, jetzt) for e in ergebnisse]
