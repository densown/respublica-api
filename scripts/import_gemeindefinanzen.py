#!/usr/bin/env python3
"""Schulden und Kassenkredite der Gemeinden je Einwohner nach `regionaldaten`.

Quelle: Regionaldatenbank, Tabelle 71327-Z-05 (Schulden der Kern- und
Extrahaushalte, Gemeinden, ab 2019). Lesen und Rechnen in
lib/gemeindefinanzen.py, Kennung wie import_regionalstatistik.py
(GENESIS_REGIO_USER, GENESIS_REGIO_PASS in der .env).

  import_gemeindefinanzen.py --land 10                 Trockenlauf: abrufen, rechnen, zaehlen
  import_gemeindefinanzen.py --land 10 --schreiben     nach regionaldaten
  ... --datei /tmp/z05.csv                             statt Abruf eine Datei lesen
  ... --bis 2025                                       Endjahr

Kennzahlen (Migration 026): schulden_je_ew, kassenkredite_je_ew, je Gemeinde,
Kreis und Land (Kreis und Land als Summe der Gemeinden). Die Statistik
erscheint einmal im Jahr; der monatliche Lauf aendert sonst nichts.
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from import_regionalstatistik import BASIS, kennung, schreibe  # noqa: E402
from lib import gemeindefinanzen as gf  # noqa: E402
from lib import regionalstatistik as rs  # noqa: E402
from lib.db import get_db  # noqa: E402
from lib.env import ROOT, load_env  # noqa: E402
from lib.log import acquire_lock, get_logger, install_signal_handlers, release_lock  # noqa: E402
from lib.quelle import Lauf  # noqa: E402

SLUG = "regionalstatistik"
LOCK_NAME = "import_gemeindefinanzen"
log = get_logger(LOCK_NAME)


def gemeinden_aus_db(conn, land: str) -> dict[str, str] | None:
    """Heutige Gemeinden des Landes mit ihrem Kreis. None ohne Verbindung."""
    if conn is None:
        return None
    cur = conn.cursor()
    cur.execute("SELECT ags, kreis FROM regionen WHERE ebene = 'gemeinde' AND land = %s AND gueltig_bis IS NULL", (land,))
    aus = {str(a): str(k) for a, k in cur.fetchall()}
    cur.close()
    return aus


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--land", required=True, help="Land (2 Stellen), z. B. 10")
    ap.add_argument("--bis", type=int, help="Endjahr")
    ap.add_argument("--datei", type=Path, help="Datei statt Abruf")
    ap.add_argument("--schreiben", action="store_true", help="in die Datenbank schreiben")
    args = ap.parse_args()

    if not acquire_lock(LOCK_NAME, log):
        return 1
    install_signal_handlers(lambda: None)
    load_env()
    k = kennung()
    if not k and not args.datei:
        log.error("GENESIS_REGIO_USER und GENESIS_REGIO_PASS fehlen in %s/.env", ROOT)
        release_lock(LOCK_NAME)
        return 2

    conn = get_db() if args.schreiben else None
    lese = conn
    if lese is None:
        try:
            lese = get_db()
        except Exception as e:  # noqa: BLE001
            log.warning("Trockenlauf ohne Abgleich mit regionen: %s", e)
    try:
        with Lauf(SLUG, conn, schreiben=args.schreiben, logger=log,
                  kontext={"land": args.land, "tabellen": [gf.TABELLE]}) as lauf:
            if args.datei:
                roh = args.datei.read_bytes()
                log.info("%s: lese %s (%d KB)", gf.TABELLE, args.datei, len(roh) // 1024)
            else:
                url, formular = gf.anfrage(BASIS, land=args.land, bis_jahr=args.bis)
                # Gemeindetabellen brauchen bei GENESIS bis zu zwei Minuten
                roh = rs.entpacke(lauf.abrufen(url, name=f"{gf.TABELLE}.csv", kopf=rs.kopf_kennung(*k), formular=formular, timeout=600))
            werte = gf.lies(roh)
            gemeinden = gemeinden_aus_db(lese, args.land)
            if gemeinden is not None:
                fremd = {r.ags for r in werte if r.ags not in gemeinden}
                if fremd:
                    log.warning("%d Gebiete nicht in regionen, uebersprungen, z. B. %s", len(fremd), sorted(fremd)[:3])
            ergebnisse = gf.rechne(werte, gemeinden)
            maengel = gf.pruefe(ergebnisse, len(gemeinden) if gemeinden else None)
            lauf.pruefen(not maengel, "; ".join(maengel))
            for kz in (gf.KENNZAHL_SCHULDEN, gf.KENNZAHL_KASSE):
                eig = [e for e in ergebnisse if e.kennzahl == kz]
                jahre = sorted({e.zeitpunkt.year for e in eig})
                je_ebene = {n: len({e.ags for e in eig if len(e.ags) == n}) for n in (8, 5, 2)}
                log.info("%s: %d Werte, %d Gemeinden, %d Kreise, %d Land, %s bis %s", kz, len(eig),
                         je_ebene[8], je_ebene[5], je_ebene[2], jahre[0] if jahre else "-", jahre[-1] if jahre else "-")
            beispiel = [e for e in ergebnisse if e.ags in ("10041100", "10044115", args.land)]
            for e in sorted(beispiel, key=lambda e: (e.ags, e.kennzahl, e.zeitpunkt))[-6:]:
                log.info("  %s %s %s: %s", e.ags, e.kennzahl, e.zeitpunkt.year, e.wert)
            zeilen = gf.zeilen_fuer_db(ergebnisse, lauf.source_id, datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0))
            if lauf.schreiben:
                neu, geaendert = schreibe(conn, zeilen)
                conn.commit()
                lauf.zaehlen(neu=neu, geaendert=geaendert)
            else:
                log.info("Trockenlauf: %d Werte wuerden geschrieben", len(zeilen))
        return 0
    except Exception:
        if conn is not None:
            conn.rollback()
        log.exception("Abbruch")
        return 1
    finally:
        for c in {id(x): x for x in (conn, lese) if x is not None}.values():
            try:
                c.close()
            except Exception:
                pass
        release_lock(LOCK_NAME)


if __name__ == "__main__":
    sys.exit(main())
