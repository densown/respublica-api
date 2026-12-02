#!/usr/bin/env python3
"""Verwaltungsgebiete VG250 (BKG) nach `regionen` und als Karten-GeoJSON fuer die App.

Fuellt die Gebietstabelle fuer ganz Deutschland (Laender, Kreise, Gemeinden)
und schreibt Einwohner, Flaeche und Dichte als erste Kennzahlen nach
`regionaldaten`. Dazu entsteht je gewuenschtem Land eine GeoJSON-Datei mit den
Gemeindegrenzen, die das Dashboard mit scripts/gemeinden-karte.mjs in fertige
SVG-Pfade uebersetzt (Muster Europakarte).

Eingabe sind drei GeoJSON-Dateien in WGS84, aus dem GeoPackage des BKG mit
ogr2ogr erzeugt (siehe lib/regionen.py). Download auf dem Server:

    wget https://daten.gdz.bkg.bund.de/produkte/vg/vg250-ew_ebenen_1231/aktuell/vg250-ew_12-31.utm32s.gpkg.ebenen.zip
    unzip -j vg250-ew_12-31.utm32s.gpkg.ebenen.zip '*.gpkg' -d /tmp/vg250
    for e in gem krs lan; do ogr2ogr -f GeoJSON -t_srs EPSG:4326 /tmp/vg250/$e.geojson /tmp/vg250/DE_VG250.gpkg vg250_$e; done

Es muss das Paket VG250-EW sein (Gebietsstand 31.12., mit Einwohnerzahl EWZ und
Flaeche KFL). Das Paket vg250_ebenen (01.01.) hat dieselben Grenzen, aber keine
EWZ und KFL; der Lauf meldet das dann als Mangel und schreibt nichts.

  import_regionen.py --gem /tmp/vg250/gem.geojson --krs /tmp/vg250/krs.geojson --lan /tmp/vg250/lan.geojson
                                       Trockenlauf: lesen, pruefen, zaehlen, nichts schreiben
  ... --schreiben                       nach regionen und regionaldaten
  ... --karte 10 --karten-dir /root/apps/dashboard/public/data
                                       schreibt gemeinden-10.geojson (Saarland) fuer die App
  ... --gebietsstand 2025-12-31        Produktstand aus der Dokumentation (aktualitaet.txt); ohne
                                       Angabe das juengste BEGINN-Datum der Laender, das kann
                                       spaeter liegen als der Produktstand
  ... --stand 2025-12-31               Stichtag der Einwohnerzahl (EWZ): im Paket VG250-EW der
                                       31.12. des Produktjahrs (Destatis-Fortschreibung); ohne
                                       Angabe der 31.12. vor dem Gebietsstand

Lauf vom 02.12.2026 auf dem Server (Produktstand 31.12.2025):
  --gebietsstand 2025-12-31 --stand 2025-12-31 --schreiben --karte 10 --karten-dir data/karten

Gebiete, die im neuen Stand fehlen (Gebietsreform), werden nicht geloescht,
sondern bekommen gueltig_bis = Gebietsstand - 1 Tag. So bleiben alte
Wahlzeilen aufloesbar.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lib import regionen as rg  # noqa: E402
from lib.db import get_db  # noqa: E402
from lib.env import load_env  # noqa: E402
from lib.log import acquire_lock, get_logger, install_signal_handlers, release_lock  # noqa: E402
from lib.quelle import Lauf  # noqa: E402

SLUG = "bkg-vg250"
LOCK_NAME = "import_regionen"
log = get_logger(LOCK_NAME)
_running = True


def _stop() -> None:
    global _running
    _running = False


def stand_vorgabe(gebietsstand: date | None) -> date:
    """EWZ im Paket VG250-EW ist die Fortschreibung zum 31.12. des Produktjahrs.

    Ist der Gebietsstand selbst ein 31.12., ist das der Stichtag; sonst der
    letzte 31.12. davor (Gebietsstand aus BEGINN liegt oft im Folgejahr).
    """
    g = gebietsstand or date.today()
    if g.month == 12 and g.day == 31:
        return g
    return date(g.year - 1, 12, 31)


def schreibe_db(conn, lauf: Lauf, alle: list[rg.Gebiet], stand: date, gebietsstand: date | None) -> None:
    jetzt = datetime.utcnow().replace(microsecond=0)
    cur = conn.cursor()
    zeilen = rg.zeilen_fuer_db(alle, lauf.source_id, jetzt)
    cur.executemany(
        """INSERT INTO regionen (ags, ebene, name, name_kurz, typ, land, kreis, flaeche_km2, einwohner,
                                 einwohner_stand, lat, lon, gueltig_ab, gueltig_bis, quelle_id, abgerufen_am)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON DUPLICATE KEY UPDATE
             ebene = VALUES(ebene), name = VALUES(name), typ = VALUES(typ), land = VALUES(land),
             kreis = VALUES(kreis), flaeche_km2 = VALUES(flaeche_km2), einwohner = VALUES(einwohner),
             einwohner_stand = VALUES(einwohner_stand), lat = VALUES(lat), lon = VALUES(lon),
             gueltig_ab = COALESCE(regionen.gueltig_ab, VALUES(gueltig_ab)), gueltig_bis = NULL,
             quelle_id = VALUES(quelle_id), abgerufen_am = VALUES(abgerufen_am)""",
        [z[:9] + (stand,) + z[10:] for z in zeilen],
    )
    neu_oder_geaendert = cur.rowcount
    # Gebiete, die es nicht mehr gibt: schliessen statt loeschen
    if gebietsstand:
        cur.execute(
            "UPDATE regionen SET gueltig_bis = %s WHERE abgerufen_am < %s AND gueltig_bis IS NULL",
            (gebietsstand - timedelta(days=1), jetzt),
        )
        if cur.rowcount:
            log.info("%d Gebiete als beendet markiert (Gebietsreform)", cur.rowcount)
    kz = rg.kennzahl_zeilen(alle, stand, lauf.source_id, jetzt)
    cur.executemany(
        """INSERT INTO regionaldaten (ags, kennzahl, zeitpunkt, wert, wert_status, quelle_id, abgerufen_am)
           VALUES (%s, %s, %s, %s, %s, %s, %s)
           ON DUPLICATE KEY UPDATE wert = VALUES(wert), wert_status = VALUES(wert_status),
             quelle_id = VALUES(quelle_id), abgerufen_am = VALUES(abgerufen_am)""",
        kz,
    )
    conn.commit()
    cur.close()
    lauf.zaehlen(neu=len(zeilen), geaendert=max(0, neu_oder_geaendert - len(zeilen)))
    log.info("%d Gebiete, %d Kennzahlwerte geschrieben", len(zeilen), len(kz))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--gem", type=Path, required=True, help="GeoJSON VG250_GEM (WGS84)")
    ap.add_argument("--krs", type=Path, required=True, help="GeoJSON VG250_KRS (WGS84)")
    ap.add_argument("--lan", type=Path, required=True, help="GeoJSON VG250_LAN (WGS84)")
    ap.add_argument("--schreiben", action="store_true", help="in die Datenbank schreiben")
    ap.add_argument("--karte", action="append", default=[], metavar="LAND",
                    help="Land (2 Stellen), fuer das eine Gemeinde-GeoJSON geschrieben wird; mehrfach moeglich")
    ap.add_argument("--karten-dir", type=Path, default=Path("data/karten"), help="Zielordner der GeoJSON-Dateien")
    ap.add_argument("--gebietsstand", type=lambda s: date.fromisoformat(s),
                    help="Produktstand laut Dokumentation (JJJJ-MM-TT); ohne Angabe juengstes BEGINN der Laender")
    ap.add_argument("--stand", type=lambda s: date.fromisoformat(s), help="Stichtag der Einwohnerzahl (JJJJ-MM-TT)")
    args = ap.parse_args()

    if not acquire_lock(LOCK_NAME, log):
        return 1
    install_signal_handlers(_stop)
    load_env()
    conn = get_db() if args.schreiben else None
    try:
        with Lauf(SLUG, conn, schreiben=args.schreiben, logger=log,
                  kontext={"gem": str(args.gem), "karten": args.karte}) as lauf:
            ebenen = {}
            for ebene, pfad in (("land", args.lan), ("kreis", args.krs), ("gemeinde", args.gem)):
                log.info("lese %s aus %s", ebene, pfad)
                ebenen[ebene] = rg.lies_vg250(pfad.read_bytes(), ebene)
                maengel = rg.pruefe_plausibel(ebenen[ebene], ebene)
                lauf.pruefen(not maengel, "; ".join(maengel))
                log.info("%s: %d Gebiete", ebene, len(ebenen[ebene]))
            # Jede Gemeinde braucht ihren Kreis, jeder Kreis sein Land
            fehlende = [g.ags for g in ebenen["gemeinde"].values() if g.kreis not in ebenen["kreis"]]
            lauf.pruefen(not fehlende, f"{len(fehlende)} Gemeinden ohne Kreis, z. B. {fehlende[:3]}")
            juengstes_beginn = max((g.gueltig_ab for g in ebenen["land"].values() if g.gueltig_ab), default=None)
            gebietsstand = args.gebietsstand or juengstes_beginn
            if not args.gebietsstand:
                log.warning("kein --gebietsstand angegeben, nehme juengstes BEGINN der Laender (%s); "
                            "Produktstand steht in aktualitaet.txt des Pakets", juengstes_beginn)
            stand = args.stand or stand_vorgabe(gebietsstand)
            log.info("Gebietsstand %s, Einwohner zum %s", gebietsstand, stand)

            for land in args.karte:
                lauf.pruefen(land in ebenen["land"], f"Land {land} gibt es nicht")
                ziel = args.karten_dir / f"gemeinden-{land}.geojson"
                n = rg.schreibe_geojson(rg.nur_land(ebenen["gemeinde"].values(), land), ziel)
                log.info("%s: %d Gemeinden, %d KB", ziel, n, ziel.stat().st_size // 1024)

            alle = [*ebenen["land"].values(), *ebenen["kreis"].values(), *ebenen["gemeinde"].values()]
            if lauf.schreiben:
                schreibe_db(conn, lauf, alle, stand, gebietsstand)
            else:
                log.info("Trockenlauf: %d Gebiete wuerden geschrieben", len(alle))
        return 0
    except Exception:
        if conn is not None:
            conn.rollback()
        log.exception("Abbruch")
        return 1
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        release_lock(LOCK_NAME)


if __name__ == "__main__":
    sys.exit(main())
