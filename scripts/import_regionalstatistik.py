#!/usr/bin/env python3
"""Kennzahlen aus der Regionaldatenbank (regionalstatistik.de) nach `regionaldaten`.

Welche Tabellen fuer welche Kennzahl geholt werden, steht in
config/regionalstatistik.json (Code, Kennzahl, Ebene, Stichtag, Merkmale).
Der GENESIS-Webservice braucht eine Kennung: kostenlos auf regionalstatistik.de
registrieren und in die .env (/root/apps/gesetze/.env) eintragen:

    GENESIS_REGIO_USER=...
    GENESIS_REGIO_PASS=...

Die Kennung geht als Kopfzeile mit (username/password), nicht in der Adresse;
mit --kennung-in-adresse fuer aeltere GENESIS-Stufen ins Formular.

  import_regionalstatistik.py --katalog '13111*'          Tabellen im Katalog suchen (Codes pruefen)
  import_regionalstatistik.py --land 10                    Trockenlauf: abrufen, lesen, zaehlen
  import_regionalstatistik.py --land 10 --schreiben        nach regionaldaten
  ... --tabelle 12411-01-01-5                              nur diese Tabelle (mehrfach moeglich)
  ... --datei 12411-01-01-5=/tmp/bev.csv                   statt Abruf eine Datei lesen (Handdownload)
  ... --bis 2024                                           Endjahr fuer den Abruf

Ohne --land holt der Lauf ganz Deutschland; das sind bei Gemeindetabellen
Hunderttausende Zeilen, GENESIS legt dann oft einen Job an statt zu antworten.
Darum erst je Land. Gebiete, die nicht in `regionen` stehen, werden gezaehlt
und uebersprungen (Gebietsreformen in anderen Laendern).

Monatlich reicht: Bevoelkerung und Beschaeftigte kommen einmal im Jahr.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lib import regionalstatistik as rs  # noqa: E402
from lib.db import get_db  # noqa: E402
from lib.env import ROOT, load_env  # noqa: E402
from lib.log import acquire_lock, get_logger, install_signal_handlers, release_lock  # noqa: E402
from lib.quelle import Lauf  # noqa: E402

SLUG = "regionalstatistik"
LOCK_NAME = "import_regionalstatistik"
BASIS = "https://www.regionalstatistik.de/genesisws/rest/2020"
KONFIG = Path(__file__).resolve().parent / "config" / "regionalstatistik.json"
log = get_logger(LOCK_NAME)
_running = True


def _stop() -> None:
    global _running
    _running = False


def kennung() -> tuple[str, str] | None:
    u, p = os.environ.get("GENESIS_REGIO_USER", "").strip(), os.environ.get("GENESIS_REGIO_PASS", "").strip()
    return (u, p) if u and p else None


def bekannte_gebiete(conn, land: str | None) -> set[str] | None:
    """AGS aus regionen, damit keine Werte fuer unbekannte Gebiete entstehen. None ohne Verbindung."""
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
        # MariaDB: 1 = neu, 2 = geaendert, 0 = unveraendert
        if cur.rowcount == 1:
            neu += 1
        elif cur.rowcount == 2:
            geaendert += 1
    cur.close()
    return neu, geaendert


def lauf_tabelle(lauf: Lauf, tabelle: rs.Tabelle, *, land: str | None, bis: int | None, datei: Path | None,
                 kopf: dict[str, str], in_adresse: tuple[str, str] | None, gebiete: set[str] | None,
                 erwartet: int | None, puffer: dict[str, bytes | str] | None = None) -> list[tuple]:
    """``puffer``: schon geladene Tabellen dieses Laufs. Eine Tabelle mit mehreren Wertvariablen
    (z. B. Ein- und Auspendler) steht mehrfach in der Konfiguration, geladen wird sie einmal."""
    if puffer is not None and tabelle.code in puffer:
        roh = puffer[tabelle.code]
    elif datei:
        roh = datei.read_bytes()
        log.info("%s: lese %s (%d KB)", tabelle.code, datei, len(roh) // 1024)
    else:
        url, formular = rs.anfrage_tabelle(BASIS, tabelle, land=land, bis_jahr=bis, kennung=in_adresse)
        # Gemeindetabellen brauchen bei GENESIS bis zu zwei Minuten
        roh = rs.entpacke(lauf.abrufen(url, name=f"{tabelle.code}.csv", kopf=kopf, formular=formular, timeout=600))
    if puffer is not None:
        puffer[tabelle.code] = roh
    werte = rs.auswahl(rs.lies_ffcsv(roh, tabelle.stichtag, wert_spalte=tabelle.wert_spalte), tabelle, land)
    if gebiete is not None:
        unbekannt = {m.ags for m in werte if m.ags not in gebiete}
        if unbekannt:
            log.warning("%s: %d Gebiete nicht in regionen, uebersprungen, z. B. %s", tabelle.code, len(unbekannt), sorted(unbekannt)[:3])
            lauf.zaehlen(uebersprungen=sum(1 for m in werte if m.ags in unbekannt))
            werte = [m for m in werte if m.ags not in unbekannt]
    maengel = rs.pruefe_plausibel(werte, tabelle, erwartet)
    lauf.pruefen(not maengel, "; ".join(maengel))
    jahre = sorted({m.zeitpunkt.year for m in werte})
    log.info("%s -> %s: %d Werte, %d Gebiete, %s bis %s%s", tabelle.code, tabelle.kennzahl, len(werte),
             len({m.ags for m in werte}), jahre[0], jahre[-1], "" if tabelle.geprueft else " (Tabelle noch nicht als geprueft markiert)")
    return rs.zeilen_fuer_db(werte, tabelle, lauf.source_id, datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--land", help="Land (2 Stellen), z. B. 10")
    ap.add_argument("--tabelle", action="append", default=[], help="nur diese Tabellencodes")
    ap.add_argument("--bis", type=int, help="Endjahr")
    ap.add_argument("--datei", action="append", default=[], metavar="CODE=PFAD", help="Datei statt Abruf")
    ap.add_argument("--schreiben", action="store_true", help="in die Datenbank schreiben")
    ap.add_argument("--katalog", metavar="MUSTER", help="Tabellen im Katalog suchen, z. B. '13111*'")
    ap.add_argument("--kennung-in-adresse", action="store_true", help="Kennung als Parameter statt Kopfzeile")
    ap.add_argument("--konfig", type=Path, default=KONFIG)
    args = ap.parse_args()

    if not acquire_lock(LOCK_NAME, log):
        return 1
    install_signal_handlers(_stop)
    load_env()
    k = kennung()
    if not k:
        log.error("GENESIS_REGIO_USER und GENESIS_REGIO_PASS fehlen in %s/.env", ROOT)
        release_lock(LOCK_NAME)
        return 2
    kopf = rs.kopf_kennung(*k)
    in_adresse = k if args.kennung_in_adresse else None
    dateien = {}
    for d in args.datei:
        code, _, pfad = d.partition("=")
        dateien[code] = Path(pfad)

    conn = get_db() if args.schreiben else None
    # Der Trockenlauf liest regionen nur zum Abgleich; ohne Datenbank laeuft er trotzdem
    lese = conn
    if lese is None and not args.katalog:
        try:
            lese = get_db()
        except Exception as e:  # noqa: BLE001
            log.warning("Trockenlauf ohne Abgleich mit regionen: %s", e)
    try:
        if args.katalog:
            with Lauf(SLUG, None, logger=log) as lauf:
                url, formular = rs.anfrage_katalog(BASIS, args.katalog)
                roh = lauf.abrufen(url, kopf=kopf, formular=formular)
                for code, inhalt in rs.katalog_eintraege(roh):
                    print(f"{code}  {inhalt}")
            return 0

        konfig_text = args.konfig.read_text(encoding="utf-8")
        tabellen = rs.lies_konfiguration(konfig_text)
        ableitungen = rs.lies_ableitungen(konfig_text)
        if args.tabelle:
            tabellen = [t for t in tabellen if t.code in args.tabelle]
            fehlt = set(args.tabelle) - {t.code for t in tabellen}
            if fehlt:
                log.error("nicht in der Konfiguration: %s", sorted(fehlt))
                return 2
        with Lauf(SLUG, conn, schreiben=args.schreiben, logger=log,
                  kontext={"land": args.land, "tabellen": [t.code for t in tabellen]}) as lauf:
            gebiete = bekannte_gebiete(lese, args.land)
            alle: list[tuple] = []
            puffer: dict[str, bytes | str] = {}
            for t in tabellen:
                if not _running:
                    break
                erwartet = None
                if gebiete is not None:
                    erwartet = sum(1 for a in gebiete if len(a) == {"land": 2, "kreis": 5, "gemeinde": 8}[t.ebene])
                alle.extend(lauf_tabelle(lauf, t, land=args.land, bis=args.bis, datei=dateien.get(t.code),
                                         kopf=kopf, in_adresse=in_adresse, gebiete=gebiete, erwartet=erwartet,
                                         puffer=puffer))
            abgeleitet = rs.ableiten(alle, ableitungen, lauf.source_id, datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0))
            for a in ableitungen:
                eig = [z for z in abgeleitet if z[1] == a.kennzahl]
                if eig:
                    log.info("abgeleitet %s = %s / %s: %d Werte, %d Gebiete", a.kennzahl, a.zaehler, a.nenner,
                             len(eig), len({z[0] for z in eig}))
            alle.extend(abgeleitet)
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
