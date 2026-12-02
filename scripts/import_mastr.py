#!/usr/bin/env python3
"""Solar-, Wind- und Speicherleistung je Gemeinde aus dem Marktstammdatenregister nach `regionaldaten`.

Quelle: Gesamtdatenexport der Bundesnetzagentur (dl-de/by-2-0), taeglich neu,
rund 3 GB als ZIP. Die Adresse wechselt mit Datum und Version, darum liest
der Lauf sie aus https://www.marktstammdatenregister.de/MaStR/Datendownload.
Das ZIP landet unter data/raw/mastr/ (nur das juengste bleibt liegen) und
wird nie entpackt; lib/mastr.py streamt die XML-Dateien.

  import_mastr.py --land 10                  Trockenlauf: laden (falls noetig), lesen, rechnen
  import_mastr.py --land 10 --schreiben      nach regionaldaten
  ... --datei PFAD.zip                       vorhandenes ZIP statt Download
  ... --ab 2000                              erstes Jahr (Stichtag 31.12.)

Kennzahlen (Migration 027): solar_mw, solar_w_je_ew, wind_mw, speicher_mw,
balkonkraftwerke; je Gemeinde, Kreis und Land, je abgeschlossenem Jahr.
Spaetere Nachmeldungen aendern alte Jahre, darum rechnet jeder Lauf alle
Jahre neu.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from import_regionalstatistik import schreibe  # noqa: E402
from lib import mastr  # noqa: E402
from lib.db import get_db  # noqa: E402
from lib.env import ROOT, load_env  # noqa: E402
from lib.log import acquire_lock, get_logger, install_signal_handlers, release_lock  # noqa: E402
from lib.quelle import Lauf  # noqa: E402

SLUG = "mastr"
LOCK_NAME = "import_mastr"
SEITE = "https://www.marktstammdatenregister.de/MaStR/Datendownload"
ZIEL = ROOT / "data" / "raw" / "mastr"
log = get_logger(LOCK_NAME)


def gemeinden_aus_db(conn, land: str) -> dict[str, str]:
    cur = conn.cursor()
    cur.execute("SELECT ags, kreis FROM regionen WHERE ebene = 'gemeinde' AND land = %s AND gueltig_bis IS NULL", (land,))
    aus = {str(a): str(k) for a, k in cur.fetchall()}
    cur.close()
    return aus


def einwohner_aus_db(conn, land: str) -> dict[tuple[str, int], float]:
    cur = conn.cursor()
    cur.execute(
        "SELECT ags, YEAR(zeitpunkt), wert FROM regionaldaten WHERE kennzahl = 'einwohner' AND ags LIKE %s "
        "AND MONTH(zeitpunkt) = 12 AND DAY(zeitpunkt) = 31 AND wert IS NOT NULL",
        (f"{land}%",),
    )
    aus = {(str(a), int(j)): float(w) for a, j, w in cur.fetchall()}
    cur.close()
    return aus


def export_holen(lauf: Lauf) -> Path:
    seite = lauf.abrufen(SEITE).decode("utf-8", errors="replace")
    url = mastr.neueste_adresse(seite)
    lauf.pruefen(url is not None, "keine Adresse fuer den Gesamtdatenexport auf der Seite Datendownload")
    ziel = ZIEL / url.rsplit("/", 1)[1]  # type: ignore[union-attr]
    if ziel.exists():
        log.info("Export liegt schon vor: %s", ziel.name)
    else:
        log.info("lade %s", url)
        lauf.laden(url, ziel, timeout=1800)  # type: ignore[arg-type]
    # Nur das juengste ZIP behalten: jedes ist rund 3 GB gross
    for alt in ZIEL.glob("Gesamtdatenexport_*.zip"):
        if alt != ziel:
            log.info("loesche alten Export %s", alt.name)
            alt.unlink()
    return ziel


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--land", required=True, help="Land (2 Stellen), z. B. 10")
    ap.add_argument("--datei", type=Path, help="vorhandenes ZIP statt Download")
    ap.add_argument("--ab", type=int, default=2000, help="erstes Jahr")
    ap.add_argument("--schreiben", action="store_true", help="in die Datenbank schreiben")
    args = ap.parse_args()

    if not acquire_lock(LOCK_NAME, log):
        return 1
    install_signal_handlers(lambda: None)
    load_env()
    conn = get_db() if args.schreiben else None
    lese = conn or get_db()
    try:
        with Lauf(SLUG, conn, schreiben=args.schreiben, logger=log, kontext={"land": args.land}) as lauf:
            pfad = args.datei or export_holen(lauf)
            gemeinden = gemeinden_aus_db(lese, args.land)
            einwohner = einwohner_aus_db(lese, args.land)
            einheiten = mastr.lies_zip(pfad, args.land, melden=lambda n, k: log.info("%s: %d Einheiten im Land", n, k))
            fremd = {e.ags for e in einheiten if e.ags not in gemeinden}
            if fremd:
                log.warning("%d Gemeindeschluessel nicht in regionen, uebersprungen: %s", len(fremd), sorted(fremd)[:5])
                lauf.zaehlen(uebersprungen=sum(1 for e in einheiten if e.ags in fremd))
            # Nur abgeschlossene Jahre: das laufende Jahr ist am 31.12. noch nicht erreicht
            jahre = range(args.ab, date.today().year)
            ergebnisse = mastr.rechne(einheiten, jahre, gemeinden, einwohner)
            maengel = mastr.pruefe(ergebnisse, args.land, len(gemeinden))
            lauf.pruefen(not maengel, "; ".join(maengel))
            letztes = date(jahre[-1], 12, 31)
            for kz in mastr.KENNZAHLEN:
                w = next((e.wert for e in ergebnisse if e.ags == args.land and e.kennzahl == kz and e.zeitpunkt == letztes), None)
                log.info("%s %s Land: %s", kz, letztes.year, w)
            zeilen = mastr.zeilen_fuer_db(ergebnisse, lauf.source_id, datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0))
            if lauf.schreiben:
                neu, geaendert = schreibe(conn, zeilen)
                conn.commit()
                lauf.zaehlen(neu=neu, geaendert=geaendert)
            else:
                log.info("Trockenlauf: %d Einheiten, %d Werte wuerden geschrieben", len(einheiten), len(zeilen))
        return 0
    except Exception:
        if conn is not None:
            conn.rollback()
        log.exception("Abbruch")
        return 1
    finally:
        try:
            lese.close()
        except Exception:
            pass
        release_lock(LOCK_NAME)


if __name__ == "__main__":
    sys.exit(main())
