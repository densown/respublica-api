"""Leser fuer die Regionaldatenbank (lib/regionalstatistik.py): ffcsv lang und breit, Auswahl, Pruefung."""
from datetime import date
from pathlib import Path

import pytest

from lib import regionalstatistik as rs

LANG = """statistics_code;statistics_label;time_code;time_label;time;1_variable_code;1_variable_label;1_variable_attribute_code;1_variable_attribute_label;2_variable_code;2_variable_label;2_variable_attribute_code;2_variable_attribute_label;value_variable_code;value_variable_label;value_unit;value;value_q
12411;Fortschreibung des Bevölkerungsstandes;STAG;Stichtag;31.12.2023;GEMEIN;Gemeinden;10041100;Saarbrücken, Landeshauptstadt;GES;Geschlecht;GESAMT;Insgesamt;BEVSTD;Bevölkerungsstand;Anzahl;181959;
12411;Fortschreibung des Bevölkerungsstandes;STAG;Stichtag;31.12.2023;GEMEIN;Gemeinden;10041100;Saarbrücken, Landeshauptstadt;GES;Geschlecht;GESM;männlich;BEVSTD;Bevölkerungsstand;Anzahl;89000;
12411;Fortschreibung des Bevölkerungsstandes;STAG;Stichtag;31.12.2024;GEMEIN;Gemeinden;10041100;Saarbrücken, Landeshauptstadt;GES;Geschlecht;GESAMT;Insgesamt;BEVSTD;Bevölkerungsstand;Anzahl;182500;
12411;Fortschreibung des Bevölkerungsstandes;STAG;Stichtag;31.12.2024;GEMEIN;Gemeinden;10041519;Völklingen, Stadt;GES;Geschlecht;GESAMT;Insgesamt;BEVSTD;Bevölkerungsstand;Anzahl;x;g
12411;Fortschreibung des Bevölkerungsstandes;STAG;Stichtag;31.12.2024;GEMEIN;Gemeinden;10041;Regionalverband Saarbrücken;GES;Geschlecht;GESAMT;Insgesamt;BEVSTD;Bevölkerungsstand;Anzahl;329000;
12411;Fortschreibung des Bevölkerungsstandes;STAG;Stichtag;31.12.2024;GEMEIN;Gemeinden;07315000;Mainz;GES;Geschlecht;GESAMT;Insgesamt;BEVSTD;Bevölkerungsstand;Anzahl;220000;
12411;Fortschreibung des Bevölkerungsstandes;STAG;Stichtag;31.12.2024;GEMEIN;Gemeinden;DG;Deutschland;GES;Geschlecht;GESAMT;Insgesamt;BEVSTD;Bevölkerungsstand;Anzahl;83000000;
"""

BREIT = """Statistik_Code;Statistik_Label;Zeit_Code;Zeit_Label;Zeit;1_Merkmal_Code;1_Merkmal_Label;1_Auspraegung_Code;1_Auspraegung_Label;2_Merkmal_Code;2_Merkmal_Label;2_Auspraegung_Code;2_Auspraegung_Label;ERW012__Sozialversicherungspflichtig_Beschaeftigte_am_Arbeitsort__Anzahl
13111;Beschäftigte;JAHR;Jahr;2023;GEMEIN;Gemeinden;10041100;Saarbrücken;GES;Geschlecht;GESAMT;Insgesamt;112345
13111;Beschäftigte;JAHR;Jahr;2024;GEMEIN;Gemeinden;10041100;Saarbrücken;GES;Geschlecht;GESAMT;Insgesamt;113.000
13111;Beschäftigte;JAHR;Jahr;2024;GEMEIN;Gemeinden;10041519;Völklingen;GES;Geschlecht;GESAMT;Insgesamt;-
13111;Beschäftigte;JAHR;Jahr;2024;GEMEIN;Gemeinden;10041519;Völklingen;GES;Geschlecht;GESM;männlich;7000
"""

BEV = rs.Tabelle(code="12411-01-01-5", kennzahl="einwohner", ebene="gemeinde", merkmale={"GES": "GESAMT"})
BESCH = rs.Tabelle(code="13111-01-03-5", kennzahl="beschaeftigte_ao", ebene="gemeinde", stichtag="06-30", merkmale={"GES": "GESAMT"})


def test_langes_format_liest_gebiet_zeit_wert_und_zeichen():
    werte = rs.lies_ffcsv(LANG.encode("utf-8"))
    sb = [m for m in werte if m.ags == "10041100" and m.zeitpunkt == date(2024, 12, 31)]
    assert len(sb) == 1 and sb[0].wert == 182500 and sb[0].merkmal("GES") == "GESAMT"
    geheim = next(m for m in werte if m.ags == "10041519")
    assert geheim.wert is None and geheim.status == "g"
    assert all(m.ags != "DG" for m in werte)


def test_auswahl_nur_land_ebene_und_insgesamt():
    werte = rs.auswahl(rs.lies_ffcsv(LANG), BEV, "10")
    schluessel = sorted((m.ags, m.zeitpunkt.isoformat()) for m in werte)
    # Kreis 10041 und Mainz fallen weg, maennlich faellt weg
    assert schluessel == [("10041100", "2023-12-31"), ("10041100", "2024-12-31"), ("10041519", "2024-12-31")]


def test_breites_format_mit_jahr_und_stichtag():
    werte = rs.auswahl(rs.lies_ffcsv(BREIT, "06-30"), BESCH, "10")
    nach = {(m.ags, m.zeitpunkt): m for m in werte}
    assert nach[("10041100", date(2024, 6, 30))].wert == 113.0 or nach[("10041100", date(2024, 6, 30))].wert == 113000
    assert nach[("10041519", date(2024, 6, 30))].wert == 0.0  # "-" heisst nichts vorhanden
    assert ("10041519", date(2024, 6, 30)) in nach and len(werte) == 3


def test_zeitpunkte():
    assert rs.zeitpunkt_aus("2024", "06-30") == date(2024, 6, 30)
    assert rs.zeitpunkt_aus("31.12.2024", "06-30") == date(2024, 12, 31)
    assert rs.zeitpunkt_aus("Juni 2024", "12-31") == date(2024, 6, 30)
    assert rs.zeitpunkt_aus("2024-02", "12-31") == date(2024, 2, 29)
    assert rs.zeitpunkt_aus("2019-12-31", "06-30") == date(2019, 12, 31)
    assert rs.zeitpunkt_aus("Quartal", "12-31") is None


def test_json_antwort_wird_als_fehler_gemeldet():
    with pytest.raises(rs.FormatFehler, match="Job"):
        rs.lies_ffcsv('{"Status": {"Code": 99, "Content": "Die Tabelle ist zu gross, ein Job wurde angelegt"}}')
    with pytest.raises(rs.FormatFehler, match="meldet 104"):
        rs.lies_ffcsv('{"Status": {"Code": 104, "Content": "Kennung ungueltig"}}')


def test_pruefung_und_db_zeilen():
    werte = rs.auswahl(rs.lies_ffcsv(LANG), BEV, "10")
    assert rs.pruefe_plausibel(werte, BEV, erwartet_gebiete=2) == []
    assert rs.pruefe_plausibel(werte, BEV, erwartet_gebiete=52)[0].startswith("12411-01-01-5: nur 2 von 52")
    assert rs.pruefe_plausibel([], BEV, None) == ["12411-01-01-5: keine Werte"]
    zeilen = rs.zeilen_fuer_db(werte, BEV, 7, "jetzt")
    assert ("10041100", "einwohner", date(2024, 12, 31), 182500.0, None, 7, "jetzt") in zeilen


def test_adressen_und_konfiguration():
    url, formular = rs.anfrage_tabelle("https://www.regionalstatistik.de/genesisws/rest/2020/", BEV, land="10", bis_jahr=2024)
    assert url == "https://www.regionalstatistik.de/genesisws/rest/2020/data/tablefile"
    assert formular["name"] == "12411-01-01-5" and formular["regionalkey"] == "10*" and formular["format"] == "ffcsv"
    assert formular["endyear"] == 2024 and "password" not in formular
    assert rs.anfrage_tabelle("b", BEV, kennung=("u", "p"))[1]["password"] == "p"
    assert rs.anfrage_katalog("b/", "13111*") == ("b/catalogue/tables", {"selection": "13111*", "area": "all", "pagelength": 100, "language": "de"})
    assert rs.kopf_kennung("u", "p") == {"username": "u", "password": "p"}
    konfig = Path(rs.__file__).resolve().parent.parent / "config" / "regionalstatistik.json"
    tabellen = rs.lies_konfiguration(konfig.read_text(encoding="utf-8"))
    assert {t.kennzahl for t in tabellen} >= {"einwohner", "beschaeftigte_ao"}
    assert all(t.ebene in ("kreis", "gemeinde") for t in tabellen)
    assert rs.katalog_eintraege('{"List": [{"Code": "13111-01-03-5", "Content": "Beschäftigte\\nGemeinden"}]}') == [("13111-01-03-5", "Beschäftigte Gemeinden")]


# So liefert GENESIS seit 2025: ISO-Datum, Insgesamt mit leerem Code, NAT als weiteres Merkmal, als ZIP
NEU = """statistics_code;statistics_label;time_code;time_label;time;1_variable_code;1_variable_label;1_variable_attribute_code;1_variable_attribute_label;2_variable_code;2_variable_label;2_variable_attribute_code;2_variable_attribute_label;3_variable_code;3_variable_label;3_variable_attribute_code;3_variable_attribute_label;value_variable_code;value_variable_label;value_unit;value;value_q
13111;Beschaeftigte;STAG;Stichtag;2025-06-30;GEMEIN;Gemeinden;10041100;Saarbruecken;GES;Geschlecht;;Insgesamt;NAT;Nationalitaet;;Insgesamt;ERW032;Beschaeftigte;Anzahl;120000;
13111;Beschaeftigte;STAG;Stichtag;2025-06-30;GEMEIN;Gemeinden;10041100;Saarbruecken;GES;Geschlecht;;Insgesamt;NAT;Nationalitaet;NATA;Auslaender;ERW032;Beschaeftigte;Anzahl;20000;
13111;Beschaeftigte;STAG;Stichtag;2025-06-30;GEMEIN;Gemeinden;10041100;Saarbruecken;GES;Geschlecht;GESW;weiblich;NAT;Nationalitaet;;Insgesamt;ERW032;Beschaeftigte;Anzahl;55000;
"""


def test_zip_iso_datum_und_leerer_code_fuer_insgesamt():
    import io
    import zipfile
    puffer = io.BytesIO()
    with zipfile.ZipFile(puffer, "w") as z:
        z.writestr("13111-01-03-5_flat.csv", NEU.encode("utf-8"))
    roh = puffer.getvalue()
    assert rs.entpacke(roh) == NEU.encode("utf-8")
    assert rs.entpacke(b"abc") == b"abc"
    tab = rs.Tabelle(code="13111-01-03-5", kennzahl="beschaeftigte_ao", ebene="gemeinde", stichtag="06-30", merkmale={"GES": "", "NAT": ""})
    werte = rs.auswahl(rs.lies_ffcsv(roh, tab.stichtag), tab, "10")
    assert [(m.ags, m.zeitpunkt, m.wert) for m in werte] == [("10041100", date(2025, 6, 30), 120000.0)]


def test_konfiguration_geprueft():
    konfig = Path(rs.__file__).resolve().parent.parent / "config" / "regionalstatistik.json"
    tabellen = {t.code: t for t in rs.lies_konfiguration(konfig.read_text(encoding="utf-8"))}
    assert set(tabellen) == {"12411-01-01-5", "13111-01-03-5", "13111-07-05-4"}
    assert all(t.geprueft for t in tabellen.values())
    assert tabellen["13111-07-05-4"].merkmale == {"GES": "", "NAT": "", "WZ08S1": "WZ08-C"}
