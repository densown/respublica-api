#!/usr/bin/env python3
"""Arbeitslose und Arbeitslosenquote je Kreis aus der BA-Statistik nach `regionaldaten`.

Quelle: Statistik der Bundesagentur fuer Arbeit, Produkt 1596 "Arbeitslose bzw.
Arbeitslosenquoten, Zeitreihe, Laender, Kreise und Gemeinden" (ZIP mit zwei
XLSX, rund 32 MB, monatlich gegen Monatsende). Ohne Schluessel abrufbar;
Nutzung frei mit Quellenangabe "Statistik der Bundesagentur fuer Arbeit".

  import_ba_arbeitsmarkt.py --land 10                       Trockenlauf: laden, lesen, zaehlen
  import_ba_arbeitsmarkt.py --land 10 --schreiben           nach regionaldaten
  ... --archiv 2024                                         Jahresarchiv (Dezember-Heft) statt aktuell, fuer den Rueckblick
  ... --datei /tmp/ba.zip                                   ZIP von Hand statt Abruf

Gelesen werden Land (2 Stellen) und Kreise (5 Stellen), Blatt "Gesamt"; die
Quote bezieht sich auf alle zivilen Erwerbspersonen. Monate stehen als
Monatsende. Jedes Heft enthaelt das laufende und das Vorjahr; aeltere Monate
kommen aus den Jahresarchiven (--archiv).
"""
from __future__ import annotations

import argparse
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lib import ba_arbeitsmarkt as ba  # noqa: E402
from lib.db import get_db  # noqa: E402
from lib.env import load_env  # noqa: E402
from lib.log import acquire_lock, get_logger, install_signal_handlers, release_lock  # noqa: E402
from lib.quelle import Lauf  # noqa: E402

SLUG = "ba-statistik"
LOCK_NAME = "import_ba_arbeitsmarkt"
BASIS = "https://statistik.arbeitsagentur.de/Statistikdaten/Detail"
PFAD = "iiia4/gemeinde-arbeitslose-quoten"
log = get_logger(LOCK_NAME)
_running = True


def _stop() -> None:
    global _running
    _running = False


def url(archiv: int | None = None) -> str:
    if archiv:
        return f"{BASIS}/{archiv}12/{PFAD}/arbeitslose-quoten-dlk-0-{archiv}12-zip.zip?__blob=publicationFile&v=1"
    return f"{BASIS}/Aktuell/{PFAD}/arbeitslose-quoten-dlk-0-zip.zip?__blob=publicationFile&v=1"


def bekannte_gebiete(conn, land: str | None) -> set[str] | None:
    if conn is None:
        return None
    cur = conn.cursor()
    if land:
        cur.execute("SELECT ags FROM regionen WHERE land = %s", (land,))
    else:
        cur.execute("SELECT ags FROM regionen")
    aus = {str(r[0]) for r in cur.fetchall()}
    cur.close()
    return aus


def schreibe(conn, zeilen: list[tuple]) -> tuple[int, int]:
    cur = conn.cursor()
    neu = geaendert = 0
    for z in zeilen:
        cur.execute(
            """INSERT INTO regionaldaten (ags, kennzahl, zeitpunkt, wert, wert_status, quelle_id, abgerufen_am)
               VALUES (%s, %s, %s, %s, %s, %s, %s)
               ON DUPLICATE KEY UPDATE wert = VALUES(wert), wert_status = VALUES(wert_status),
                 quelle_id = VALUES(quelle_id), abgerufen_am = VALUES(abgerufen_am)""",
            z,
        )
        if cur.rowcount == 1:
            neu += 1
        elif cur.rowcount == 2:
            geaendert += 1
    cur.close()
    return neu, geaendert


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--land", help="Land (2 Stellen), z. B. 10")
    ap.add_argument("--archiv", type=int, help="Jahresarchiv (Dezember-Heft dieses Jahres)")
    ap.add_argument("--datei", type=Path, help="ZIP von Hand statt Abruf")
    ap.add_argument("--schreiben", action="store_true", help="in die Datenbank schreiben")
    args = ap.parse_args()

    if not acquire_lock(LOCK_NAME, log):
        return 1
    install_signal_handlers(_stop)
    load_env()
    conn = get_db() if args.schreiben else None
    lese = conn
    if lese is None:
        try:
            lese = get_db()
        except Exception as e:  # noqa: BLE001
            log.warning("Trockenlauf ohne Abgleich mit regionen: %s", e)
    try:
        with Lauf(SLUG, conn, schreiben=args.schreiben, logger=log,
                  kontext={"land": args.land, "archiv": args.archiv}) as lauf:
            if args.datei:
                roh = args.datei.read_bytes()
                log.info("lese %s (%d MB)", args.datei, len(roh) >> 20)
            else:
                with tempfile.TemporaryDirectory() as tmp:
                    ziel = lauf.laden(url(args.archiv), Path(tmp) / "ba.zip", timeout=600)
                    roh = ziel.read_bytes()
                log.info("geladen: %d MB", len(roh) >> 20)
            mappen = ba.dateien_im_zip(roh)
            del roh
            gebiete = bekannte_gebiete(lese, args.land)
            erwartet = sum(1 for a in gebiete if len(a) == 5) if gebiete else None
            jetzt = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
            alle: list[tuple] = []
            for kennzahl, xlsx in mappen.items():
                if not _running:
                    break
                werte = ba.lies_mappe(xlsx, land=args.land)
                if gebiete is not None:
                    unbekannt = {m.ags for m in werte if m.ags not in gebiete}
                    if unbekannt:
                        log.warning("%s: %d Gebiete nicht in regionen, uebersprungen, z. B. %s", kennzahl, len(unbekannt), sorted(unbekannt)[:3])
                        lauf.zaehlen(uebersprungen=sum(1 for m in werte if m.ags in unbekannt))
                        werte = [m for m in werte if m.ags not in unbekannt]
                maengel = ba.pruefe(werte, kennzahl, erwartet)
                lauf.pruefen(not maengel, "; ".join(maengel))
                if werte:
                    monate = sorted({m.zeitpunkt for m in werte})
                    log.info("%s: %d Werte, %d Gebiete, %s bis %s", kennzahl, len(werte), len({m.ags for m in werte}), monate[0], monate[-1])
                alle.extend((m.ags, kennzahl, m.zeitpunkt, m.wert, m.status, lauf.source_id, jetzt) for m in werte)
            if lauf.schreiben:
                neu, geaendert = schreibe(conn, alle)
                conn.commit()
                lauf.zaehlen(neu=neu, geaendert=geaendert)
            else:
                log.info("Trockenlauf: %d Werte wuerden geschrieben", len(alle))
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
