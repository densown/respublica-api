"""Schulden der Gemeinden (lib/gemeindefinanzen.py): Schluessel, Lesen, je Einwohner, Kreis- und Landessumme."""
from datetime import date

from lib import gemeindefinanzen as gf

KOPF = "statistics_code;statistics_label;time_code;time_label;time;1_variable_code;1_variable_label;1_variable_attribute_code;1_variable_attribute_label;2_variable_code;2_variable_label;2_variable_attribute_code;2_variable_attribute_label;value_variable_code;value_variable_label;value_unit;value;value_q"


def z(jahr, schluessel_code, schluessel, code, merkmal, wert, ebene="FGEMEIN"):
    return f"71327;Schulden;JAHR;Jahr;{jahr};{ebene};Gemeinden;{schluessel};Name;SDSZG1;Glaeubiger;{merkmal};x;{code};Schulden;EUR;{wert};"


ZEILEN = [
    # Saarbruecken: 1.000 Einwohner, 3 Mio. nicht-oeffentlich, Kassenkredite 1 Mio. + "-"
    z(2024, "", "F1004101000", "FINBEV", "", "1000"),
    z(2024, "", "F1004101000", "SDKHGV1", "SDSZG101", "3000000"),
    z(2024, "", "F1004101000", "SDKHGV1", "SDSZG102", "500000"),
    z(2024, "", "F1004101000", "SDKHGV1", "SDART10103", "1000000"),
    z(2024, "", "F1004101000", "SDKHGV1", "SDART10202", "-"),
    z(2024, "", "F1004101000", "SDKHGV1", "", "3500000"),
    # Sulzbach: 500 Einwohner, 500.000 nicht-oeffentlich, Kassenkredite "-"
    z(2024, "", "F1004105180", "FINBEV", "", "500"),
    z(2024, "", "F1004105180", "SDKHGV1", "SDSZG101", "500000"),
    z(2024, "", "F1004105180", "SDKHGV1", "SDART10103", "-"),
    z(2024, "", "F1004105180", "SDKHGV1", "SDART10202", "-"),
    # Verwaltung des Regionalverbands und dieselbe Gemeinde unter FAMTGEM: beide nicht zaehlen
    z(2024, "", "F1004100001", "SDKHGV1", "SDSZG101", "9999999"),
    z(2024, "", "F10041018000000", "SDKHGV1", "SDSZG101", "3000000", ebene="FAMTGEM"),
    z(2024, "", "F10041", "SDKHGV1", "SDSZG101", "99999999", ebene="FKREISE"),
]
CSV = "\n".join([KOPF, *ZEILEN]) + "\n"


def test_schluessel_zu_ags():
    assert gf.ags_aus_schluessel("F1004105180") == "10041518"
    assert gf.ags_aus_schluessel("F1004101000") == "10041100"
    assert gf.ags_aus_schluessel("F1004100001") is None
    assert gf.ags_aus_schluessel("F10041") is None
    assert gf.ags_aus_schluessel("10041518") is None


def test_lesen_nur_gemeinden_und_gesuchte_zeilen():
    roh = gf.lies(CSV)
    assert {r.ags for r in roh} == {"10041100", "10041518"}
    sb = {r.groesse: r.wert for r in roh if r.ags == "10041100" and r.groesse != "kasse"}
    assert sb == {"bev": 1000, "schulden": 3000000}
    assert all(r.jahr == date(2024, 12, 31) for r in roh)


def test_je_einwohner_und_summen():
    erg = {(e.ags, e.kennzahl): e.wert for e in gf.rechne(gf.lies(CSV), {"10041100": "10041", "10041518": "10041"})}
    assert erg[("10041100", gf.KENNZAHL_SCHULDEN)] == 3000
    assert erg[("10041100", gf.KENNZAHL_KASSE)] == 1000
    assert erg[("10041518", gf.KENNZAHL_KASSE)] == 0
    # Kreis und Land: 3,5 Mio. / 1.500 Einwohner
    assert erg[("10041", gf.KENNZAHL_SCHULDEN)] == round(3500000 / 1500, 2)
    assert erg[("10", gf.KENNZAHL_KASSE)] == round(1000000 / 1500, 2)


def test_keine_summe_wenn_gemeinde_fehlt():
    erg = gf.rechne(gf.lies(CSV), {"10041100": "10041", "10041518": "10041", "10041111": "10041"})
    assert not [e for e in erg if len(e.ags) < 8]


def test_geheimer_kassenkredit_ist_unbekannt():
    csv = CSV.replace(z(2024, "", "F1004105180", "SDKHGV1", "SDART10103", "-"), z(2024, "", "F1004105180", "SDKHGV1", "SDART10103", "x"))
    erg = {(e.ags, e.kennzahl): e for e in gf.rechne(gf.lies(csv), {"10041100": "10041", "10041518": "10041"})}
    assert erg[("10041518", gf.KENNZAHL_KASSE)].wert is None
    assert ("10041", gf.KENNZAHL_KASSE) not in erg
    assert erg[("10041", gf.KENNZAHL_SCHULDEN)].wert is not None


def test_pruefung():
    erg = gf.rechne(gf.lies(CSV), {"10041100": "10041", "10041518": "10041"})
    assert gf.pruefe(erg, 2) == []
    assert gf.pruefe(erg, 52)


def test_anfrage_nutzt_eigene_regionalvariable():
    url, f = gf.anfrage("https://x/rest/2020", land="10")
    assert url.endswith("/data/tablefile") and f["regionalvariable"] == "FAMTGEM" and f["regionalkey"] == "F10*"
