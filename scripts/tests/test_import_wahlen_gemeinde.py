"""Gemeindezeilen aus GERDA fuer den Gemeindeatlas (import_wahlen.py --ebene gemeinde)."""
import pandas as pd

import import_wahlen as iw


def _df():
    return pd.DataFrame([
        # Saarbruecken, AGS als Zahl ohne fuehrende Null (GERDA-Eigenheit), CDU und CSU getrennt
        {"ags": 10041100, "ags_name": "Saarbrücken", "state": 10, "election_year": 2022, "election_date": "2022-03-27",
         "eligible_voters": 130000, "number_voters": 78000, "valid_votes": 77000, "invalid_votes": 1000,
         "turnout": 0.6, "cdu": 0.25, "csu": 0.0, "spd": 0.45, "gruene": 0.05, "afd": 0.06, "far_right": 0.06},
        # Voelklingen ohne turnout: wird aus Waehlern und Berechtigten gerechnet
        {"ags": "10041519", "ags_name": "Völklingen", "state": 10, "election_year": 2022, "election_date": "2022-03-27",
         "eligible_voters": 30000, "number_voters": 15000, "valid_votes": 14800, "invalid_votes": 200,
         "turnout": None, "cdu": 0.3, "csu": None, "spd": 0.4, "gruene": 0.03, "afd": 0.08, "far_right": 0.08},
        # Mainz: anderes Land, faellt weg
        {"ags": "07315000", "ags_name": "Mainz", "state": 7, "election_year": 2021, "election_date": "2021-03-14",
         "eligible_voters": 1, "number_voters": 1, "valid_votes": 1, "invalid_votes": 0,
         "turnout": 1.0, "cdu": 0.2, "csu": 0, "spd": 0.3, "gruene": 0.3, "afd": 0.05, "far_right": 0.05},
    ])


def test_gemeindezeilen_nur_fuer_das_land_mit_acht_stellen():
    df = iw.gemeinde_frame(_df(), "state", "10")
    assert list(df["ags"]) == ["10041100", "10041519"]
    sb = df.iloc[0]
    assert sb["ebene"] == "gemeinde" and sb["county"] == "10041" and sb["state"] == "10"
    assert sb["ags_name"] == "Saarbrücken" and sb["election_year"] == 2022
    assert abs(sb["cdu_csu"] - 0.25) < 1e-9 and sb["winning_party"] == "spd"
    assert abs(sb["other"] - (1 - 0.25 - 0.45 - 0.05 - 0.06)) < 1e-9
    assert sb["election_type"] == "" and sb["round"] == 0
    vk = df.iloc[1]
    assert abs(vk["turnout"] - 0.5) < 1e-9  # 15000 / 30000


def test_zeilen_fuer_die_datenbank_tragen_die_ebene():
    rows = iw.df_to_rows(iw.gemeinde_frame(_df(), "municipal", "10"))
    assert all(r["ebene"] == "gemeinde" for r in rows)
    kreis = iw.df_to_rows(iw.aggregate_to_kreis(_df(), "state"))
    assert all(r["ebene"] == "kreis" for r in kreis)  # Vorgabe fuer den alten Weg
    assert "%(ebene)s" in iw.INSERT_SQL


def test_gemeindedateien_erkennt_bundestagswahl_je_gemeinde(tmp_path):
    (tmp_path / "state_harm.csv").write_text("ags,election_year\n10041100,2022\n")
    (tmp_path / "state_unharm.csv").write_text("ags,election_year\n10041100,2022\n")
    (tmp_path / "federal_muni_harm.csv").write_text("ags,election_year\n10041100,2021\n")
    (tmp_path / "federal_cty_harm.csv").write_text("county_code,election_year\n10041,2021\n")
    (tmp_path / "mayoral.csv").write_text("ags,election_year\n10041100,2019\n")
    dateien = iw.gemeinde_dateien(sorted(tmp_path.glob("*.csv")))
    namen = [p.name for _, p in dateien]
    assert "federal_cty_harm.csv" not in namen and "mayoral.csv" not in namen
    assert namen.index("state_harm.csv") < namen.index("state_unharm.csv")
    assert ("federal", tmp_path / "federal_muni_harm.csv") in dateien


def test_lies_land_zeilen_filtert_stueckweise(tmp_path):
    # 7 Zeilen, Stueckgroesse 3: das Land liegt ueber zwei Stuecke verteilt, AGS teils als Zahl
    zeilen = ["ags,ags_name,election_year,spd"]
    zeilen += [f"0731500{i},Mainz{i},2021,0.3" for i in range(3)]
    zeilen += ["10041100,Saarbrücken,2022,0.45", "7315003,Mainz3,2021,0.3", "10041519,Völklingen,2022,0.4", "10046111,Weiskirchen,2022,0.3"]
    p = tmp_path / "state_harm_25.csv"
    p.write_text("\n".join(zeilen), encoding="utf-8")
    df = iw.lies_land_zeilen(p, "10", chunk=3)
    assert list(df["ags"]) == ["10041100", "10041519", "10046111"]
    leer = iw.lies_land_zeilen(p, "16", chunk=3)
    assert len(leer) == 0 and "ags" in leer.columns
