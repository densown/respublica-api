"""Leser fuer die Verwaltungsgebiete VG250 des BKG (Gemeinden, Kreise, Laender).

Eingabe sind GeoJSON-Dateien in WGS84 (EPSG:4326), je Ebene eine:
VG250_GEM, VG250_KRS, VG250_LAN aus dem Paket **VG250-EW** (Gebietsstand
31.12., mit Einwohnern). Das Paket "vg250_ebenen" (Gebietsstand 01.01.) hat
dieselben Grenzen, aber keine Felder EWZ und KFL; pruefe_plausibel meldet das.
Das BKG liefert die Ebenen als GeoPackage oder Shapefile in UTM32; die
Umwandlung macht ogr2ogr (Paket gdal-bin):

    ogr2ogr -f GeoJSON -t_srs EPSG:4326 gem.geojson DE_VG250.gpkg vg250_gem

Felder, die hier gelesen werden (Dokumentation VG250 des BKG):
    AGS     Amtlicher Gemeindeschluessel (8 Stellen Gemeinde, 5 Kreis, 2 Land)
    GEN     Name
    BEZ     Bezeichnung (Stadt, Gemeinde, Landkreis, Kreisfreie Stadt, ...)
    GF      Geofaktor: 4 = Land mit Struktur. 1 bis 3 sind Wasserflaechen oder
            Gebiete ohne Struktur, sie werden ausgelassen.
    EWZ     Einwohnerzahl (Fortschreibung, Stand im Feld EWZ-Stichtag der Doku,
            in der Regel 31.12. des Vorvorjahres)
    KFL     Katasterflaeche in km2
    BEGINN  Gebietsstand seit

Ein Gebiet kann aus mehreren Features bestehen (Exklaven, Inseln); sie werden
zu einem MultiPolygon zusammengefasst. Der Mittelpunkt ist der
flaechengewichtete Schwerpunkt des groessten Rings, gut genug fuer
Beschriftungen und die Suche.
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Iterable

EBENEN = {"gemeinde": 8, "kreis": 5, "land": 2}


class FormatFehler(Exception):
    """Die Datei sieht nicht aus wie VG250."""


@dataclass
class Gebiet:
    ags: str
    ebene: str
    name: str
    typ: str | None
    land: str
    kreis: str | None
    flaeche_km2: float | None
    einwohner: int | None
    gueltig_ab: date | None
    polygone: list[list[list[list[float]]]] = field(default_factory=list)  # MultiPolygon-Koordinaten

    @property
    def mittelpunkt(self) -> tuple[float, float] | None:
        """(lat, lon) des groessten Rings."""
        bester, beste_flaeche = None, -1.0
        for poly in self.polygone:
            if not poly:
                continue
            ring = poly[0]
            f = abs(_ring_flaeche(ring))
            if f > beste_flaeche:
                bester, beste_flaeche = ring, f
        if not bester:
            return None
        lon, lat = _ring_schwerpunkt(bester)
        return round(lat, 5), round(lon, 5)

    def geojson_feature(self) -> dict[str, Any]:
        return {
            "type": "Feature",
            "properties": {"ags": self.ags, "name": self.name, "typ": self.typ, "kreis": self.kreis, "land": self.land},
            "geometry": {"type": "MultiPolygon", "coordinates": self.polygone},
        }


def _ring_flaeche(ring: list[list[float]]) -> float:
    s = 0.0
    n = len(ring)
    for i in range(n):
        x1, y1 = ring[i][0], ring[i][1]
        x2, y2 = ring[(i + 1) % n][0], ring[(i + 1) % n][1]
        s += x1 * y2 - x2 * y1
    return s / 2.0


def _ring_schwerpunkt(ring: list[list[float]]) -> tuple[float, float]:
    a = _ring_flaeche(ring)
    if abs(a) < 1e-12:
        xs = [p[0] for p in ring]
        ys = [p[1] for p in ring]
        return sum(xs) / len(xs), sum(ys) / len(ys)
    cx = cy = 0.0
    n = len(ring)
    for i in range(n):
        x1, y1 = ring[i][0], ring[i][1]
        x2, y2 = ring[(i + 1) % n][0], ring[(i + 1) % n][1]
        k = x1 * y2 - x2 * y1
        cx += (x1 + x2) * k
        cy += (y1 + y2) * k
    return cx / (6 * a), cy / (6 * a)


def _datum(v: Any) -> date | None:
    if not v:
        return None
    s = str(v)[:10]
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%d.%m.%Y"):
        try:
            from datetime import datetime

            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def _zahl(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


def _runden(koordinaten: Any, stellen: int) -> Any:
    if isinstance(koordinaten, (int, float)):
        return round(koordinaten, stellen)
    return [_runden(k, stellen) for k in koordinaten]


def lies_vg250(text: str | bytes, ebene: str, *, stellen: int = 5) -> dict[str, Gebiet]:
    """Liest eine VG250-Ebene als GeoJSON. Liefert Gebiete nach AGS, Geometrie als MultiPolygon.

    Nur Features mit GF = 4 (Land mit Struktur). Koordinaten werden auf
    ``stellen`` Nachkommastellen gerundet (5 Stellen sind rund einen Meter).
    """
    if ebene not in EBENEN:
        raise ValueError(f"Ebene {ebene!r} unbekannt")
    laenge = EBENEN[ebene]
    daten = json.loads(text)
    if daten.get("type") != "FeatureCollection" or "features" not in daten:
        raise FormatFehler("keine FeatureCollection")
    gebiete: dict[str, Gebiet] = {}
    for f in daten["features"]:
        p = f.get("properties") or {}
        if "AGS" not in p or "GEN" not in p:
            raise FormatFehler("Felder AGS und GEN fehlen, ist das VG250?")
        gf = p.get("GF")
        if gf is not None and int(gf) != 4:
            continue
        ags = str(p["AGS"]).strip()
        if len(ags) != laenge or not ags.isdigit():
            raise FormatFehler(f"AGS {ags!r} passt nicht zur Ebene {ebene} ({laenge} Stellen)")
        geom = f.get("geometry") or {}
        if geom.get("type") == "Polygon":
            teile = [geom["coordinates"]]
        elif geom.get("type") == "MultiPolygon":
            teile = geom["coordinates"]
        else:
            raise FormatFehler(f"Geometrie {geom.get('type')!r} bei {ags}")
        teile = _runden(teile, stellen)
        g = gebiete.get(ags)
        if g is None:
            ewz = _zahl(p.get("EWZ"))
            g = Gebiet(
                ags=ags,
                ebene=ebene,
                name=str(p["GEN"]).strip(),
                typ=(str(p["BEZ"]).strip() or None) if p.get("BEZ") else None,
                land=ags[:2],
                kreis=ags[:5] if ebene == "gemeinde" else (ags if ebene == "kreis" else None),
                flaeche_km2=_zahl(p.get("KFL")),
                einwohner=int(ewz) if ewz is not None and ewz >= 0 else None,
                gueltig_ab=_datum(p.get("BEGINN")),
            )
            gebiete[ags] = g
        else:
            # Mehrere Features je Gebiet: Flaeche nur einmal zaehlen, wenn KFL je Feature steht
            kfl = _zahl(p.get("KFL"))
            if kfl is not None and g.flaeche_km2 is not None and abs(kfl - g.flaeche_km2) > 0.01:
                g.flaeche_km2 = round(g.flaeche_km2 + kfl, 2)
        g.polygone.extend(teile)
    if not gebiete:
        raise FormatFehler("keine Gebiete mit GF = 4")
    return gebiete


def pruefe_plausibel(gebiete: dict[str, Gebiet], ebene: str) -> list[str]:
    """Liefert Beanstandungen (leer = in Ordnung). Zahl der Gebiete nach Ebene, Namen, Flaechen."""
    erwartet = {"land": (16, 16), "kreis": (380, 420), "gemeinde": (10000, 11500)}[ebene]
    maengel = []
    n = len(gebiete)
    if not erwartet[0] <= n <= erwartet[1]:
        maengel.append(f"{n} Gebiete auf Ebene {ebene}, erwartet {erwartet[0]} bis {erwartet[1]}")
    ohne_name = [g.ags for g in gebiete.values() if not g.name]
    if ohne_name:
        maengel.append(f"{len(ohne_name)} Gebiete ohne Namen")
    ohne_geom = [g.ags for g in gebiete.values() if not g.polygone]
    if ohne_geom:
        maengel.append(f"{len(ohne_geom)} Gebiete ohne Geometrie")
    laender = {g.land for g in gebiete.values()}
    if ebene != "land" and len(laender) < 16:
        maengel.append(f"nur {len(laender)} Laender vertreten")
    # Das Paket "vg250_ebenen" hat keine Einwohner und Flaechen, nur "vg250-ew_ebenen".
    # Ohne beide Felder ist der Lauf technisch sauber, aber der Atlas bleibt leer.
    mit_ewz = sum(1 for g in gebiete.values() if g.einwohner is not None)
    mit_kfl = sum(1 for g in gebiete.values() if g.flaeche_km2 is not None)
    if mit_ewz < n / 2 or mit_kfl < n / 2:
        maengel.append(
            f"Einwohner bei {mit_ewz} und Flaeche bei {mit_kfl} von {n} Gebieten: "
            "ist das VG250-EW (mit EWZ und KFL)? vg250_ebenen hat die Felder nicht"
        )
    return maengel


def nur_land(gebiete: Iterable[Gebiet], land: str) -> list[Gebiet]:
    return sorted((g for g in gebiete if g.land == land), key=lambda g: g.ags)


def schreibe_geojson(gebiete: Iterable[Gebiet], ziel: Path, *, stellen: int = 4) -> int:
    """Schreibt die Gebiete als FeatureCollection fuer die App (Koordinaten auf ``stellen`` gerundet,
    4 Stellen sind rund 10 m, mehr braucht eine Karte des ganzen Landes nicht). Liefert die Zahl der Features."""
    features = []
    for g in gebiete:
        f = g.geojson_feature()
        f["geometry"]["coordinates"] = _runden(f["geometry"]["coordinates"], stellen)
        features.append(f)
    ziel.parent.mkdir(parents=True, exist_ok=True)
    ziel.write_text(
        json.dumps({"type": "FeatureCollection", "features": features}, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    return len(features)


def zeilen_fuer_db(gebiete: Iterable[Gebiet], quelle_id: int | None, jetzt: Any) -> list[tuple]:
    """Tupel in der Spaltenreihenfolge von regionen (ohne Geometrie)."""
    out = []
    for g in gebiete:
        mp = g.mittelpunkt
        out.append((
            g.ags, g.ebene, g.name, None, g.typ, g.land, g.kreis,
            g.flaeche_km2, g.einwohner, None,
            mp[0] if mp else None, mp[1] if mp else None,
            g.gueltig_ab, None, quelle_id, jetzt,
        ))
    return out


def kennzahl_zeilen(gebiete: Iterable[Gebiet], stand: date, quelle_id: int | None, jetzt: Any) -> list[tuple]:
    """Einwohner, Flaeche und Dichte aus VG250 als Zeilen fuer regionaldaten (ags, kennzahl, zeitpunkt, wert, status, quelle_id, abgerufen_am)."""
    out = []
    for g in gebiete:
        if g.flaeche_km2 is not None:
            out.append((g.ags, "flaeche_km2", stand, g.flaeche_km2, None, quelle_id, jetzt))
        if g.einwohner is not None:
            out.append((g.ags, "einwohner", stand, g.einwohner, None, quelle_id, jetzt))
            if g.flaeche_km2:
                out.append((g.ags, "einwohner_je_km2", stand, round(g.einwohner / g.flaeche_km2, 1), None, quelle_id, jetzt))
    return out
