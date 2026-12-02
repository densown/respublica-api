"""Leser fuer die Gemeinde- und Kreiszeitreihe der BA-Statistik (Produkt 1596).

"Arbeitslose bzw. Arbeitslosenquoten, Zeitreihe, Laender, Kreise und Gemeinden"
kommt als ZIP mit zwei Arbeitsmappen:

- ``YYYYMM_Heft_pol_SGBI_Arbeitslose.xlsx``
- ``YYYYMM_Heft_pol_SGBI_ArbeitslosenQuoten.xlsx`` (bezogen auf alle zivilen Erwerbspersonen)

Im Blatt ``Gesamt`` steht eine Kopfzeile mit den Monaten als Datum (Spalten
ab D), davor Jahresdurchschnitt des Vorjahrs und gleitender Durchschnitt.
Spalte A ist "AGS Name", z. B. "10041 Regionalverband Saarbruecken". Noch nicht
veroeffentlichte Monate stehen leer oder als ``...``; ``*`` heisst anonymisiert.
Der "Datenstand" im Kopftext ist nicht verlaesslich, der Stand ergibt sich aus
dem juengsten Monat mit Werten.
"""
from __future__ import annotations

import calendar
import io
import re
import zipfile
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

BLATT = "Gesamt"
ZEICHEN = {"*": "g", "...": "k", ".": "k", "-": "0", "x": "g"}
AGS_NAME = re.compile(r"^\s*(\d{2}|\d{5}|\d{8}|\d{9})\s+(.+?)\s*$")


class FormatFehler(Exception):
    """Die Datei hat nicht die erwartete Form."""


@dataclass(frozen=True)
class Messwert:
    ags: str
    name: str
    zeitpunkt: date
    wert: float | None
    status: str | None


def monatsende(d: date) -> date:
    return date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])


def _als_monat(v: Any) -> date | None:
    if isinstance(v, datetime):
        return monatsende(v.date())
    if isinstance(v, date):
        return monatsende(v)
    if isinstance(v, str):
        m = re.fullmatch(r"\s*(\d{4})-(\d{2})(?:-\d{2})?\s*", v) or None
        if m:
            return monatsende(date(int(m.group(1)), int(m.group(2)), 1))
        m = re.fullmatch(r"\s*(\d{1,2})\.(\d{4})\s*", v)
        if m:
            return monatsende(date(int(m.group(2)), int(m.group(1)), 1))
    return None


def _zahl(v: Any) -> tuple[float | None, str | None, bool]:
    """(wert, status, veroeffentlicht). Leere Zellen sind noch nicht veroeffentlichte Monate."""
    if v is None:
        return None, None, False
    if isinstance(v, (int, float)):
        return float(v), None, True
    s = str(v).strip()
    if not s:
        return None, None, False
    if s in ZEICHEN:
        if s == "...":
            return None, None, False
        return (0.0, None, True) if ZEICHEN[s] == "0" else (None, ZEICHEN[s], True)
    if re.fullmatch(r"\d{1,3}(\.\d{3})+(,\d+)?", s):
        s = s.replace(".", "")
    try:
        return float(s.replace(",", ".")), None, True
    except ValueError:
        return None, "u", True


def dateien_im_zip(daten: bytes) -> dict[str, bytes]:
    """{'arbeitslose': xlsx, 'arbeitslosenquote': xlsx} aus dem ZIP der BA."""
    aus: dict[str, bytes] = {}
    with zipfile.ZipFile(io.BytesIO(daten)) as z:
        for n in z.namelist():
            klein = n.lower()
            if not klein.endswith(".xlsx"):
                continue
            if "quoten" in klein:
                aus["arbeitslosenquote"] = z.read(n)
            elif "arbeitslose" in klein:
                aus["arbeitslose"] = z.read(n)
    if set(aus) != {"arbeitslose", "arbeitslosenquote"}:
        raise FormatFehler(f"ZIP enthaelt nicht beide Arbeitsmappen: {sorted(aus)}")
    return aus


def lies_mappe(xlsx: bytes, *, land: str | None = None, ebenen: tuple[int, ...] = (2, 5)) -> list[Messwert]:
    """Blatt Gesamt lesen. ``ebenen``: Schluessellaengen (2 Land, 5 Kreis, 8/9 Gemeinde)."""
    from openpyxl import load_workbook

    wb = load_workbook(io.BytesIO(xlsx), read_only=True, data_only=True)
    if BLATT not in wb.sheetnames:
        raise FormatFehler(f"Blatt {BLATT} fehlt, vorhanden: {wb.sheetnames[:6]}")
    ws = wb[BLATT]
    monate: dict[int, date] | None = None
    aus: list[Messwert] = []
    for zeile in ws.iter_rows(values_only=True):
        if monate is None:
            # Kopfzeile: die erste Zeile mit mindestens drei Monatsangaben
            kandidat = {i: m for i, v in enumerate(zeile) if (m := _als_monat(v))}
            if len(kandidat) >= 3:
                monate = kandidat
            continue
        if not zeile or zeile[0] is None:
            continue
        m = AGS_NAME.match(str(zeile[0]))
        if not m:
            continue
        ags, name = m.group(1), m.group(2)
        if len(ags) == 9:
            # Gemeindeverbaende tragen neun Stellen; ohne eigenen Platz im Datenmodell
            continue
        if len(ags) not in ebenen or (land and not ags.startswith(land)):
            continue
        for i, zp in monate.items():
            if i >= len(zeile):
                continue
            wert, status, da = _zahl(zeile[i])
            if da:
                aus.append(Messwert(ags, name, zp, wert, status))
    wb.close()
    if monate is None:
        raise FormatFehler("keine Kopfzeile mit Monaten gefunden")
    return aus


def pruefe(werte: list[Messwert], kennzahl: str, erwartet_kreise: int | None) -> list[str]:
    maengel = []
    if not werte:
        return [f"{kennzahl}: keine Werte"]
    juengst = max(m.zeitpunkt for m in werte)
    kreise = {m.ags for m in werte if len(m.ags) == 5 and m.zeitpunkt == juengst}
    if erwartet_kreise and len(kreise) < erwartet_kreise:
        maengel.append(f"{kennzahl}: im juengsten Monat {juengst} nur {len(kreise)} von {erwartet_kreise} Kreisen")
    if kennzahl == "arbeitslosenquote":
        aus_dem_rahmen = [m for m in werte if m.wert is not None and not 0 <= m.wert <= 40]
        if aus_dem_rahmen:
            maengel.append(f"{kennzahl}: {len(aus_dem_rahmen)} Quoten ausserhalb 0 bis 40 %")
    else:
        negativ = [m for m in werte if m.wert is not None and m.wert < 0]
        if negativ:
            maengel.append(f"{kennzahl}: {len(negativ)} negative Werte")
    return maengel
