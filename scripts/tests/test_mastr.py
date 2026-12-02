"""Marktstammdatenregister (lib/mastr.py): Adresse, Streaming aus dem ZIP, Leistung am Jahresende."""
import io
import zipfile
from datetime import date

from lib import mastr


def einheit(tag, ags, kw, start, status="35", still=None, art=None, system="472"):
    teile = [f"<EinheitMastrNummer>X</EinheitMastrNummer><Gemeindeschluessel>{ags}</Gemeindeschluessel>",
             f"<Inbetriebnahmedatum>{start}</Inbetriebnahmedatum><EinheitSystemstatus>{system}</EinheitSystemstatus>",
             f"<EinheitBetriebsstatus>{status}</EinheitBetriebsstatus><Bruttoleistung>{kw}</Bruttoleistung>"]
    if still:
        teile.append(f"<DatumEndgueltigeStilllegung>{still}</DatumEndgueltigeStilllegung>")
    if art:
        teile.append(f"<ArtDerSolaranlage>{art}</ArtDerSolaranlage>")
    return f"<{tag}>{''.join(teile)}</{tag}>"


def xml(wurzel, *einheiten):
    return f"<?xml version='1.0' encoding='UTF-16'?><{wurzel}>{''.join(einheiten)}</{wurzel}>".encode("utf-16")


def export():
    puffer = io.BytesIO()
    with zipfile.ZipFile(puffer, "w") as z:
        z.writestr("EinheitenSolar_1.xml", xml("EinheitenSolar",
            einheit("EinheitSolar", "10041100", "10.000", "2010-05-01"),
            einheit("EinheitSolar", "10041100", "0.800", "2023-04-01", art="2961"),
            einheit("EinheitSolar", "05515000", "99.000", "2010-01-01"),
            einheit("EinheitSolar", "10041100", "50.000", "2030-01-01", status="31"),
        ))
        z.writestr("EinheitenSolar_2.xml", xml("EinheitenSolar",
            einheit("EinheitSolar", "10041518", "1000.000", "2015-06-01", status="38", still="2022-03-01"),
            einheit("EinheitSolar", "10041518", "5.000", "2012-06-01", status="38"),
            einheit("EinheitSolar", "10041518", "7.000", "2012-06-01", system="572"),
        ))
        z.writestr("EinheitenWind.xml", xml("EinheitenWind", einheit("EinheitWind", "10041518", "3000.000", "2020-10-10")))
        z.writestr("EinheitenStromSpeicher_1.xml", xml("EinheitenStromSpeicher", einheit("EinheitStromSpeicher", "10041100", "5.000", "2021-01-01")))
    puffer.seek(0)
    return puffer


GEMEINDEN = {"10041100": "10041", "10041518": "10041"}


def test_adresse_juengster_export():
    seite = '<a href="https://download.marktstammdatenregister.de/Gesamtdatenexport_20261201_26.1.zip">x</a> ' \
            '<a href="https://download.marktstammdatenregister.de/Gesamtdatenexport_20261202_26.2.zip">y</a>'
    assert mastr.neueste_adresse(seite).endswith("20261202_26.2.zip")
    assert mastr.neueste_adresse("nichts") is None


def test_lesen_filtert_land_planung_geloescht_und_stillgelegt_ohne_datum():
    e = mastr.lies_zip(export(), "10")
    assert len(e) == 5
    assert {x.art for x in e} == {"solar", "wind", "speicher"}
    assert sum(1 for x in e if x.stecker) == 1


def test_leistung_am_jahresende():
    erg = {(r.ags, r.kennzahl, r.zeitpunkt.year): r.wert for r in mastr.rechne(mastr.lies_zip(export(), "10"), range(2019, 2025), GEMEINDEN,
                                                                                {("10041100", 2023): 1000.0, ("10", 2023): 2000.0})}
    # 2021: 10 kW Saarbruecken + 1.000 kW Freiflaeche Sulzbach, Wind 3 MW, Speicher 5 kW
    assert erg[("10041518", "solar_mw", 2021)] == 1.0
    assert erg[("10", "solar_mw", 2021)] == 1.01
    assert erg[("10041", "wind_mw", 2021)] == 3.0
    assert erg[("10", "speicher_mw", 2021)] == 0.005
    # 2022 stillgelegt, 2023 ein Balkonkraftwerk dazu
    assert erg[("10041518", "solar_mw", 2022)] == 0.0
    assert erg[("10041100", "balkonkraftwerke", 2023)] == 1
    assert erg[("10041100", "solar_w_je_ew", 2023)] == 10.8
    assert erg[("10", "solar_w_je_ew", 2023)] == 5.4
    assert ("10041518", "solar_w_je_ew", 2023) not in erg


def test_pruefung():
    erg = mastr.rechne(mastr.lies_zip(export(), "10"), range(2019, 2025), GEMEINDEN)
    assert mastr.pruefe(erg, "10", 1) == []
    assert mastr.pruefe(erg, "10", 52)
