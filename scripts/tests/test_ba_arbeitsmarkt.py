"""Leser fuer die BA-Zeitreihe Laender, Kreise, Gemeinden (lib/ba_arbeitsmarkt.py)."""
import io
import zipfile
from datetime import date, datetime

import pytest
from openpyxl import Workbook

from lib import ba_arbeitsmarkt as ba


def _mappe(zeilen, blatt="Gesamt") -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = blatt
    ws.append(["Arbeitslose - Zeitreihe"])
    ws.append(["Datenstand: Januar 2026"])
    for _ in range(7):
        ws.append([])
    ws.append(["Region", "JD 2025", "gleitend", datetime(2026, 9, 1), datetime(2026, 10, 1), datetime(2026, 11, 1), datetime(2026, 12, 1)])
    ws.append([None, 1, 2, 3, 4, 5, 6])
    for z in zeilen:
        ws.append(z)
    puffer = io.BytesIO()
    wb.save(puffer)
    return puffer.getvalue()


ARBEITSLOSE = [
    ["10 Saarland", 37000, 37500, 38100, 38300, 38473, None],
    ["10041 Regionalverband Saarbrücken", 17000, 17200, 17500, 17600, 17628, "..."],
    ["10041100 Saarbrücken, Landeshauptstadt", 12000, 12100, 12200, 12300, 12350, None],
    ["10042 Merzig-Wadern", 2100, 2150, "*", 2190, "2.205", None],
    ["07315 Mainz, kreisfreie Stadt", 6000, 6100, 6200, 6300, 6400, None],
    ["Saarland zusammen", 1, 2, 3, 4, 5, None],
]


def test_mappe_liest_land_und_kreise_mit_monatsende_und_zeichen():
    werte = ba.lies_mappe(_mappe(ARBEITSLOSE), land="10")
    assert {m.ags for m in werte} == {"10", "10041", "10042"}
    sb = sorted((m for m in werte if m.ags == "10041"), key=lambda m: m.zeitpunkt)
    assert [(m.zeitpunkt, m.wert) for m in sb] == [(date(2026, 9, 30), 17500.0), (date(2026, 10, 31), 17600.0), (date(2026, 11, 30), 17628.0)]
    mzg = {m.zeitpunkt: m for m in werte if m.ags == "10042"}
    assert mzg[date(2026, 9, 30)].wert is None and mzg[date(2026, 9, 30)].status == "g"
    assert mzg[date(2026, 11, 30)].wert == 2205.0
    # Dezember ist noch nicht veroeffentlicht: kein Wert, auch kein leerer
    assert not any(m.zeitpunkt == date(2026, 12, 31) for m in werte)


def test_gemeinden_nur_auf_wunsch():
    werte = ba.lies_mappe(_mappe(ARBEITSLOSE), land="10", ebenen=(8,))
    assert {m.ags for m in werte} == {"10041100"}


def test_zip_und_pruefung():
    puffer = io.BytesIO()
    with zipfile.ZipFile(puffer, "w") as z:
        z.writestr("202611_Heft_pol_SGBI_Arbeitslose.xlsx", _mappe(ARBEITSLOSE))
        z.writestr("202611_Heft_pol_SGBI_ArbeitslosenQuoten.xlsx", _mappe([["10041 Regionalverband Saarbrücken", 9.5, 9.6, 9.7, 9.8, 9.9, None]]))
    mappen = ba.dateien_im_zip(puffer.getvalue())
    assert set(mappen) == {"arbeitslose", "arbeitslosenquote"}
    quoten = ba.lies_mappe(mappen["arbeitslosenquote"], land="10")
    assert max(quoten, key=lambda m: m.zeitpunkt).wert == 9.9
    assert ba.pruefe(quoten, "arbeitslosenquote", 1) == []
    assert ba.pruefe(quoten, "arbeitslosenquote", 6)[0].startswith("arbeitslosenquote: im juengsten Monat 2026-11-30 nur 1 von 6")
    assert ba.pruefe([], "arbeitslose", 6) == ["arbeitslose: keine Werte"]
    with pytest.raises(ba.FormatFehler):
        ba.dateien_im_zip(_zip_mit("nur.txt"))


def _zip_mit(name: str) -> bytes:
    puffer = io.BytesIO()
    with zipfile.ZipFile(puffer, "w") as z:
        z.writestr(name, b"x")
    return puffer.getvalue()


def test_ohne_blatt_oder_kopfzeile():
    with pytest.raises(ba.FormatFehler):
        ba.lies_mappe(_mappe(ARBEITSLOSE, blatt="Anderes"))
    wb = Workbook()
    wb.active.title = "Gesamt"
    wb.active.append(["10041 Regionalverband Saarbrücken", 1, 2])
    p = io.BytesIO()
    wb.save(p)
    with pytest.raises(ba.FormatFehler):
        ba.lies_mappe(p.getvalue())
