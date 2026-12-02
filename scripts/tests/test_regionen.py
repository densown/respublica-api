"""Leser der Verwaltungsgebiete VG250 (lib/regionen.py)."""
import json

import pytest

from lib import regionen as rg


def _feature(ags, gen, bez, gf, ewz, kfl, ringe, beginn="2025-01-01"):
    return {
        "type": "Feature",
        "properties": {"AGS": ags, "GEN": gen, "BEZ": bez, "GF": gf, "EWZ": ewz, "KFL": kfl, "BEGINN": beginn},
        "geometry": {"type": "Polygon", "coordinates": ringe},
    }


QUADRAT = [[[6.9, 49.2], [7.1, 49.2], [7.1, 49.4], [6.9, 49.4], [6.9, 49.2]]]
KLEIN = [[[7.2, 49.2], [7.25, 49.2], [7.25, 49.25], [7.2, 49.25], [7.2, 49.2]]]

GEM = json.dumps({
    "type": "FeatureCollection",
    "features": [
        _feature("10041100", "Saarbrücken", "Landeshauptstadt", 4, 181959, 167.52, QUADRAT),
        # zweites Feature derselben Gemeinde: Exklave, Flaeche steht erneut
        _feature("10041100", "Saarbrücken", "Landeshauptstadt", 4, 181959, 167.52, KLEIN),
        _feature("10042111", "Beckingen", "Gemeinde", 4, 15000, 51.123456, KLEIN),
        # Wasserflaeche ohne Struktur faellt weg
        _feature("10042111", "Beckingen", "Gemeinde", 1, 0, 0.5, KLEIN),
    ],
})


def test_liest_gemeinden_fasst_teile_zusammen_und_laesst_wasser_weg():
    g = rg.lies_vg250(GEM, "gemeinde")
    assert set(g) == {"10041100", "10042111"}
    sb = g["10041100"]
    assert sb.name == "Saarbrücken" and sb.typ == "Landeshauptstadt"
    assert sb.land == "10" and sb.kreis == "10041"
    assert sb.einwohner == 181959 and sb.flaeche_km2 == 167.52  # nicht doppelt gezaehlt
    assert len(sb.polygone) == 2
    assert sb.gueltig_ab.isoformat() == "2025-01-01"
    lat, lon = sb.mittelpunkt
    assert abs(lat - 49.3) < 0.001 and abs(lon - 7.0) < 0.001  # Schwerpunkt des grossen Quadrats
    assert len(g["10042111"].polygone) == 1


def test_falsche_ebene_oder_fremde_datei_sind_fehler():
    with pytest.raises(rg.FormatFehler):
        rg.lies_vg250(GEM, "kreis")
    with pytest.raises(rg.FormatFehler):
        rg.lies_vg250(json.dumps({"type": "FeatureCollection", "features": [
            {"type": "Feature", "properties": {"name": "x"}, "geometry": None}]}), "gemeinde")
    with pytest.raises(rg.FormatFehler):
        rg.lies_vg250(json.dumps({"type": "Topology"}), "gemeinde")


def test_plausibilitaet_meldet_zu_wenige_gebiete():
    g = rg.lies_vg250(GEM, "gemeinde")
    maengel = rg.pruefe_plausibel(g, "gemeinde")
    assert any("2 Gebiete" in m for m in maengel)
    assert any("Laender" in m for m in maengel)
    assert not any("VG250-EW" in m for m in maengel)  # EWZ und KFL sind da


def test_plausibilitaet_meldet_fehlende_einwohner_und_flaeche():
    # Paket vg250_ebenen: Grenzen ja, EWZ und KFL nein
    ohne = json.loads(GEM)
    for f in ohne["features"]:
        f["properties"].pop("EWZ", None)
        f["properties"].pop("KFL", None)
    g = rg.lies_vg250(json.dumps(ohne), "gemeinde")
    assert g["10041100"].einwohner is None and g["10041100"].flaeche_km2 is None
    maengel = rg.pruefe_plausibel(g, "gemeinde")
    assert any("VG250-EW" in m and "0 von 2" in m for m in maengel)


def test_geojson_fuer_die_app_und_db_zeilen(tmp_path):
    g = rg.lies_vg250(GEM, "gemeinde")
    ziel = tmp_path / "gemeinden-10.geojson"
    n = rg.schreibe_geojson(rg.nur_land(g.values(), "10"), ziel)
    assert n == 2
    daten = json.loads(ziel.read_text(encoding="utf-8"))
    f = daten["features"][0]
    assert f["properties"] == {"ags": "10041100", "name": "Saarbrücken", "typ": "Landeshauptstadt", "kreis": "10041", "land": "10"}
    assert f["geometry"]["type"] == "MultiPolygon"
    assert rg.nur_land(g.values(), "08") == []

    zeilen = rg.zeilen_fuer_db(g.values(), 7, "2026-12-02 12:00:00")
    assert len(zeilen) == 2 and zeilen[0][0] == "10041100" and zeilen[0][14] == 7
    kz = rg.kennzahl_zeilen(g.values(), rg.date(2024, 12, 31), 7, "x")
    namen = {(z[0], z[1]) for z in kz}
    assert ("10041100", "einwohner_je_km2") in namen and len(kz) == 6
    dichte = next(z for z in kz if z[0] == "10041100" and z[1] == "einwohner_je_km2")
    assert dichte[3] == round(181959 / 167.52, 1)


def test_stand_vorgabe_passt_zum_ew_paket():
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location("import_regionen", Path(__file__).resolve().parents[1] / "import_regionen.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.stand_vorgabe(rg.date(2025, 12, 31)) == rg.date(2025, 12, 31)  # Produktstand 31.12.
    assert mod.stand_vorgabe(rg.date(2026, 2, 18)) == rg.date(2025, 12, 31)  # juengstes BEGINN im Folgejahr
