"""Leser fuer den GENESIS-Webservice der Regionaldatenbank (regionalstatistik.de).

Die Regionaldatenbank liefert Tabellen als "Flat File CSV" (ffcsv). Seit der
GENESIS-Version 2024 ist das ein langes Format mit einer Zeile je Wert
(Spalten ``time``, ``1_variable_attribute_code`` ... ``value``), davor ein
breites Format mit einer Wertspalte je Merkmal (``Zeit``, ``1_Auspraegung_Code``,
``BEVSTD__Bevoelkerungsstand__Anzahl``). Beide kommen vor, deshalb liest
``lies_ffcsv`` beide und gibt dieselben Messwerte zurueck.

Abruf: Der Webservice nimmt seit 2025 nur noch POST mit Formulardaten an
(GET gibt 405), deshalb liefern ``anfrage_tabelle`` und ``anfrage_katalog``
Adresse und Formular getrennt. Tabellen kommen trotz ``compress=false`` als
ZIP mit einer CSV darin; ``entpacke`` holt sie heraus.

Regionale Schluessel in der Datenbank: Land zwei Stellen (``10``), Kreis fuenf
(``10041``), Gemeinde acht (``10041100``); ``DG`` ist Deutschland gesamt und
wird uebersprungen. Qualitaetszeichen statt Wert (``-``, ``.``, ``...``, ``x``,
``/``) landen als ``wert=None`` mit ``status`` (``x`` = geheim, ``.`` = keine
Angabe, ``-`` = nichts vorhanden, also 0).
"""
from __future__ import annotations

import calendar
import csv
import io
import json
import re
import zipfile
from dataclasses import dataclass
from datetime import date
from collections.abc import Iterable
from typing import Any
from urllib.parse import urlencode

MONATE = {
    "januar": 1, "februar": 2, "märz": 3, "maerz": 3, "april": 4, "mai": 5, "juni": 6,
    "juli": 7, "august": 8, "september": 9, "oktober": 10, "november": 11, "dezember": 12,
}
# Zeichen der amtlichen Statistik anstelle eines Werts
STATUS = {"-": "0", ".": "k", "...": "k", "x": "g", "/": "u", "X": "g", "()": "u"}


class FormatFehler(Exception):
    """Die Antwort ist kein ffcsv, das wir lesen koennen."""


@dataclass(frozen=True)
class Messwert:
    ags: str
    zeitpunkt: date
    wert: float | None
    status: str | None
    merkmale: tuple[tuple[str, str], ...] = ()

    def merkmal(self, code: str) -> str | None:
        for k, v in self.merkmale:
            if k == code:
                return v
        return None


@dataclass(frozen=True)
class Tabelle:
    """Eine Zeile aus config/regionalstatistik.json."""
    code: str
    kennzahl: str
    ebene: str
    stichtag: str = "12-31"
    merkmale: dict[str, str] | None = None
    wert_spalte: str | None = None
    ab_jahr: int = 1995
    geprueft: bool = False
    hinweis: str | None = None
    negativ_erlaubt: bool = False  # z. B. Pendelsaldo

    @staticmethod
    def aus(d: dict[str, Any]) -> Tabelle:
        return Tabelle(
            code=str(d["tabelle"]), kennzahl=str(d["kennzahl"]), ebene=str(d.get("ebene", "gemeinde")),
            stichtag=str(d.get("stichtag", "12-31")), merkmale=d.get("merkmale") or None,
            wert_spalte=d.get("wert_spalte"), ab_jahr=int(d.get("ab_jahr", 1995)),
            geprueft=bool(d.get("geprueft", False)), hinweis=d.get("hinweis"),
            negativ_erlaubt=bool(d.get("negativ_erlaubt", False)),
        )


@dataclass(frozen=True)
class Ableitung:
    """Kennzahl als Quotient zweier anderer, gerechnet aus den Werten desselben Laufs
    (``abgeleitet`` in config/regionalstatistik.json), z. B. Auspendlerquote."""
    kennzahl: str
    zaehler: str
    nenner: str
    faktor: float = 100.0
    dezimalen: int = 1

    @staticmethod
    def aus(d: dict[str, Any]) -> Ableitung:
        return Ableitung(kennzahl=str(d["kennzahl"]), zaehler=str(d["zaehler"]), nenner=str(d["nenner"]),
                         faktor=float(d.get("faktor", 100)), dezimalen=int(d.get("dezimalen", 1)))


def lies_konfiguration(text: str) -> list[Tabelle]:
    daten = json.loads(text)
    return [Tabelle.aus(d) for d in daten["tabellen"]]


def lies_ableitungen(text: str) -> list[Ableitung]:
    return [Ableitung.aus(d) for d in json.loads(text).get("abgeleitet", [])]


# --- Adressen -------------------------------------------------------------

def anfrage_tabelle(basis: str, tabelle: Tabelle, *, land: str | None = None, bis_jahr: int | None = None,
                    kennung: tuple[str, str] | None = None) -> tuple[str, dict[str, Any]]:
    """Adresse und Formular fuer data/tablefile im ffcsv (POST). Die Kennung gehoert in die
    Kopfzeilen (``kopf_kennung``); nur wer ``kennung`` mitgibt, bekommt sie ins Formular."""
    q: dict[str, Any] = {
        "name": tabelle.code, "area": "all", "format": "ffcsv", "compress": "false",
        "startyear": tabelle.ab_jahr, "language": "de",
    }
    if bis_jahr:
        q["endyear"] = bis_jahr
    if land:
        q["regionalkey"] = f"{land}*"
    if kennung:
        q["username"], q["password"] = kennung
    return f"{basis.rstrip('/')}/data/tablefile", q


def anfrage_katalog(basis: str, muster: str) -> tuple[str, dict[str, Any]]:
    return f"{basis.rstrip('/')}/catalogue/tables", {"selection": muster, "area": "all", "pagelength": 100, "language": "de"}


def kopf_kennung(benutzer: str, passwort: str) -> dict[str, str]:
    return {"username": benutzer, "password": passwort}


# --- Lesen ----------------------------------------------------------------

def entpacke(daten: bytes | str) -> bytes | str:
    """ZIP (beginnt mit PK) -> Inhalt der ersten Datei darin; alles andere unveraendert."""
    if isinstance(daten, bytes) and daten[:4] == b"PK\x03\x04":
        with zipfile.ZipFile(io.BytesIO(daten)) as z:
            namen = [n for n in z.namelist() if not n.endswith("/")]
            if not namen:
                raise FormatFehler("ZIP ohne Datei")
            return z.read(namen[0])
    return daten


def _text(daten: bytes | str) -> str:
    daten = entpacke(daten)
    if isinstance(daten, str):
        return daten
    for enc in ("utf-8-sig", "cp1252"):
        try:
            return daten.decode(enc)
        except UnicodeDecodeError:
            continue
    return daten.decode("utf-8", errors="replace")


def pruefe_antwort(daten: bytes | str) -> None:
    """GENESIS antwortet bei Fehlern und zu grossen Tabellen mit JSON statt CSV."""
    t = _text(daten).lstrip()
    if t.startswith("{"):
        try:
            j = json.loads(t)
        except json.JSONDecodeError:
            raise FormatFehler("Antwort ist weder CSV noch lesbares JSON")
        status = j.get("Status") or j.get("status") or {}
        code = status.get("Code") if isinstance(status, dict) else None
        text = status.get("Content") if isinstance(status, dict) else str(j)[:200]
        if code in (99, 98) or (isinstance(text, str) and "Job" in text):
            raise FormatFehler(f"Tabelle zu gross, GENESIS hat einen Job angelegt: {text}. "
                               "Mit --land oder --ab einschraenken und spaeter abholen.")
        raise FormatFehler(f"GENESIS meldet {code}: {text}")
    if not t:
        raise FormatFehler("leere Antwort")


def _zahl(s: str) -> tuple[float | None, str | None]:
    s = (s or "").strip()
    if s in STATUS:
        return (0.0, None) if STATUS[s] == "0" else (None, STATUS[s])
    if not s:
        return None, "k"
    # deutsches Dezimalkomma, Tausenderpunkte kommen im ffcsv nicht vor
    try:
        return float(s.replace(",", ".")), None
    except ValueError:
        return None, "u"


def zeitpunkt_aus(zeit: str, stichtag: str) -> date | None:
    """"2024" -> Stichtag des Jahres; "31.12.2024" oder "2024-12-31" -> dieser Tag; "Juni 2024" -> Monatsende."""
    z = (zeit or "").strip()
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", z)
    if m:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    m = re.fullmatch(r"(\d{1,2})\.(\d{1,2})\.(\d{4})", z)
    if m:
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
    m = re.fullmatch(r"(\d{4})", z)
    if m:
        mon, tag = (int(x) for x in stichtag.split("-"))
        return date(int(m.group(1)), mon, tag)
    m = re.fullmatch(r"([A-Za-zäöüÄÖÜ]+)\s+(\d{4})", z)
    if m and m.group(1).lower() in MONATE:
        j, mon = int(m.group(2)), MONATE[m.group(1).lower()]
        return date(j, mon, calendar.monthrange(j, mon)[1])
    m = re.fullmatch(r"(\d{4})-(\d{2})", z)
    if m:
        j, mon = int(m.group(1)), int(m.group(2))
        return date(j, mon, calendar.monthrange(j, mon)[1])
    return None


def _trenner(kopf: str) -> str:
    return ";" if kopf.count(";") >= kopf.count(",") else ","


def _ags(s: str) -> str | None:
    s = (s or "").strip()
    if not s or s == "DG" or not s.isdigit() or len(s) not in (2, 5, 8):
        return None
    return s


def lies_ffcsv(daten: bytes | str, stichtag: str = "12-31", *, wert_spalte: str | None = None) -> list[Messwert]:
    """ffcsv (lang oder breit) in Messwerte. ``wert_spalte`` waehlt im breiten
    Format die Spalte (Teilstring reicht), ohne Angabe die erste Wertspalte."""
    pruefe_antwort(daten)
    text = _text(daten)
    erste = text.split("\n", 1)[0]
    leser = csv.DictReader(io.StringIO(text), delimiter=_trenner(erste))
    felder = leser.fieldnames or []
    if "value" in felder and "time" in felder:
        return _lies_lang(leser, stichtag, wert_spalte)
    if any(f.endswith("_Auspraegung_Code") for f in felder) or "Zeit" in felder:
        return _lies_breit(leser, felder, stichtag, wert_spalte)
    raise FormatFehler(f"unbekannte Spalten: {felder[:8]}")


def _merkmale(zeile: dict[str, str], code_muster: str, wert_muster: str) -> tuple[tuple[str, str], ...]:
    aus = []
    i = 1
    while f"{i}_{code_muster}" in zeile:
        aus.append((zeile[f"{i}_{code_muster}"].strip(), zeile[f"{i}_{wert_muster}"].strip()))
        i += 1
    return tuple(aus)


def _lies_lang(leser: csv.DictReader, stichtag: str, wert_spalte: str | None) -> list[Messwert]:
    aus: list[Messwert] = []
    for z in leser:
        if wert_spalte and wert_spalte not in (z.get("value_variable_code", "") + " " + z.get("value_variable_label", "")):
            continue
        merkmale = _merkmale(z, "variable_code", "variable_attribute_code")
        ags = next((_ags(v) for k, v in merkmale if k in ("KREISE", "GEMEIN", "DLAND", "GEMEIN01", "KREISE01")), None)
        if ags is None:
            ags = next((_ags(v) for _, v in merkmale if _ags(v)), None)
        zp = zeitpunkt_aus(z.get("time", ""), stichtag)
        if not ags or not zp:
            continue
        wert, status = _zahl(z.get("value", ""))
        rest = tuple((k, v) for k, v in merkmale if _ags(v) != ags)
        aus.append(Messwert(ags, zp, wert, status, rest))
    return aus


def _lies_breit(leser: csv.DictReader, felder: list[str], stichtag: str, wert_spalte: str | None) -> list[Messwert]:
    meta = re.compile(r"^(\d+_|Statistik_|Zeit)")
    wertspalten = [f for f in felder if f and not meta.match(f)]
    if wert_spalte:
        wertspalten = [f for f in wertspalten if wert_spalte in f] or wertspalten
    if not wertspalten:
        raise FormatFehler("keine Wertspalte gefunden")
    spalte = wertspalten[0]
    aus: list[Messwert] = []
    for z in leser:
        merkmale = _merkmale(z, "Merkmal_Code", "Auspraegung_Code")
        ags = next((_ags(v) for k, v in merkmale if k in ("KREISE", "GEMEIN", "DLAND", "GEMEIN01", "KREISE01")), None)
        if ags is None:
            ags = next((_ags(v) for _, v in merkmale if _ags(v)), None)
        zp = zeitpunkt_aus(z.get("Zeit", ""), stichtag)
        if not ags or not zp:
            continue
        wert, status = _zahl(z.get(spalte, ""))
        rest = tuple((k, v) for k, v in merkmale if _ags(v) != ags)
        aus.append(Messwert(ags, zp, wert, status, rest))
    return aus


# --- Auswahl und Pruefung -------------------------------------------------

def passt(m: Messwert, tabelle: Tabelle, land: str | None) -> bool:
    """Nur die Ebene der Tabelle, nur das Land, nur die gewuenschten Merkmale (z. B. Geschlecht insgesamt)."""
    if land and not m.ags.startswith(land):
        return False
    laenge = {"land": 2, "kreis": 5, "gemeinde": 8}[tabelle.ebene]
    if len(m.ags) != laenge:
        return False
    for code, wert in (tabelle.merkmale or {}).items():
        if (m.merkmal(code) or "") != wert:
            return False
    return True


def auswahl(messwerte: Iterable[Messwert], tabelle: Tabelle, land: str | None) -> list[Messwert]:
    """Gefiltert und je Gebiet und Zeitpunkt genau ein Wert (der letzte gewinnt)."""
    eindeutig: dict[tuple[str, date], Messwert] = {}
    for m in messwerte:
        if passt(m, tabelle, land):
            eindeutig[(m.ags, m.zeitpunkt)] = m
    return list(eindeutig.values())


def pruefe_plausibel(werte: list[Messwert], tabelle: Tabelle, erwartet_gebiete: int | None) -> list[str]:
    maengel = []
    if not werte:
        maengel.append(f"{tabelle.code}: keine Werte")
        return maengel
    negativ = [m for m in werte if m.wert is not None and m.wert < 0]
    if negativ and not tabelle.negativ_erlaubt:
        maengel.append(f"{tabelle.code}: {len(negativ)} negative Werte")
    gebiete = {m.ags for m in werte}
    if erwartet_gebiete and len(gebiete) < erwartet_gebiete * 0.9:
        maengel.append(f"{tabelle.code}: nur {len(gebiete)} von {erwartet_gebiete} Gebieten")
    juengst = max(m.zeitpunkt for m in werte)
    ohne = [m for m in werte if m.zeitpunkt == juengst and m.wert is None]
    if len(ohne) > len(gebiete) / 2:
        maengel.append(f"{tabelle.code}: im juengsten Jahr {juengst} fehlt mehr als die Haelfte der Werte")
    return maengel


def zeilen_fuer_db(werte: Iterable[Messwert], tabelle: Tabelle, quelle_id: int | None, jetzt: Any) -> list[tuple]:
    """(ags, kennzahl, zeitpunkt, wert, wert_status, quelle_id, abgerufen_am) fuer regionaldaten."""
    return [(m.ags, tabelle.kennzahl, m.zeitpunkt, m.wert, m.status, quelle_id, jetzt) for m in werte]


def katalog_eintraege(daten: bytes | str) -> list[tuple[str, str]]:
    """(Code, Inhalt) aus catalogue/tables."""
    j = json.loads(_text(daten))
    liste = j.get("List") or j.get("list") or []
    return [(str(e.get("Code", "")), str(e.get("Content", "")).replace("\n", " ")) for e in liste]


def ableiten(zeilen: Iterable[tuple], ableitungen: Iterable[Ableitung], quelle_id: int | None, jetzt: Any) -> list[tuple]:
    """Zeilen fuer abgeleitete Kennzahlen aus den DB-Zeilen desselben Laufs. Nur wo Zaehler und
    Nenner fuer dasselbe Gebiet und denselben Stichtag einen Wert haben und der Nenner nicht 0 ist."""
    wert: dict[tuple[str, str, date], float] = {}
    for ags, kz, zp, w, *_ in zeilen:
        if w is not None:
            wert[(kz, ags, zp)] = float(w)
    aus: list[tuple] = []
    for a in ableitungen:
        for (kz, ags, zp), z in sorted(wert.items()):
            if kz != a.zaehler:
                continue
            n = wert.get((a.nenner, ags, zp))
            if n:
                aus.append((ags, a.kennzahl, zp, round(z / n * a.faktor, a.dezimalen), None, quelle_id, jetzt))
    return aus
