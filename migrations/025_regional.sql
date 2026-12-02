-- 025: Regionaldaten (Gemeindeatlas, Stufe 1)
--
-- Fundament fuer den Gemeindeatlas (/saarland in der App, spaeter weitere
-- Laender). Drei Tabellen tragen alle regionalen Kennzahlen ausser Wahlen:
--
--   regionen        Gebiete: Laender (AGS 2), Kreise (5), Gemeinden (8).
--                   Fuer ganz Deutschland gefuellt (BKG VG250), die App zeigt
--                   zunaechst nur das Saarland. Gebietsreformen: alte AGS
--                   bleiben mit gueltig_bis stehen, damit alte Wahlzeilen
--                   aufloesbar bleiben.
--   kennzahlen      Katalog: was eine Kennzahl ist, Einheit, Takt, feinste
--                   Ebene, Quelle (data_sources.slug). Steuert Karte und
--                   Steckbrief, ohne dass die App je Kennzahl Code braucht.
--   regionaldaten   Die Werte: ein Wert je Gebiet, Kennzahl und Zeitpunkt.
--                   Jahr als JJJJ-12-31, Monat als JJJJ-MM-01, Stichtag wie
--                   angegeben. wert NULL mit wert_status = Kennzeichen der
--                   Quelle ('x' geheim gehalten, '.' nicht vorhanden,
--                   'p' vorlaeufig mit Wert).
--   plz_gemeinden   PLZ zu Gemeinde fuer die Suche (eine PLZ kann mehrere
--                   Gemeinden treffen).
--
-- Wahlen bleiben in `wahlen`. Neue Spalte ebene trennt Kreis- von
-- Gemeindezeilen; alle bestehenden Zeilen sind Kreise, alle bestehenden
-- Abfragen filtern auf ebene = 'kreis' (api/routes/wahlen.js), damit sich
-- nichts aendert, bis die App Gemeinden anfordert.
--
-- Geometrie liegt nicht in der Datenbank. scripts/import_regionen.py schreibt
-- sie als GeoJSON je Land fuer die App (Muster: Europakarte).
--
-- Anwenden: neue Tabellen, eine Spalte mit Vorgabe und Zeilen in data_sources
-- (braucht 022). ALTER TABLE wahlen schreibt 50.000 Zeilen um, dauert wenige
-- Sekunden. Der Autodeploy haelt bei dieser Migration an, bis sie von Hand
-- eingespielt ist.

CREATE TABLE IF NOT EXISTS regionen (
  ags             VARCHAR(8)    NOT NULL,
  ebene           ENUM('land','kreis','gemeinde') NOT NULL,
  name            VARCHAR(120)  NOT NULL,
  name_kurz       VARCHAR(80)   NULL,
  typ             VARCHAR(40)   NULL,
  land            CHAR(2)       NOT NULL,
  kreis           VARCHAR(5)    NULL,
  flaeche_km2     DECIMAL(10,2) NULL,
  einwohner       INT UNSIGNED  NULL,
  einwohner_stand DATE          NULL,
  lat             DECIMAL(8,5)  NULL,
  lon             DECIMAL(8,5)  NULL,
  gueltig_ab      DATE          NULL,
  gueltig_bis     DATE          NULL,
  quelle_id       INT           NULL,
  abgerufen_am    DATETIME      NOT NULL,
  PRIMARY KEY (ags),
  KEY idx_regionen_land_ebene (land, ebene),
  KEY idx_regionen_kreis (kreis)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS kennzahlen (
  slug             VARCHAR(60)   NOT NULL,
  name_de          VARCHAR(120)  NOT NULL,
  name_en          VARCHAR(120)  NOT NULL,
  einheit          VARCHAR(20)   NOT NULL,
  dezimalen        TINYINT       NOT NULL DEFAULT 1,
  takt             ENUM('monat','quartal','jahr','stichtag') NOT NULL,
  ebene_min        ENUM('kreis','gemeinde') NOT NULL,
  bereich          VARCHAR(30)   NOT NULL,
  quelle_slug      VARCHAR(50)   NOT NULL,
  beschreibung_de  VARCHAR(500)  NULL,
  beschreibung_en  VARCHAR(500)  NULL,
  sortierung       SMALLINT      NOT NULL DEFAULT 100,
  aktiv            TINYINT(1)    NOT NULL DEFAULT 1,
  PRIMARY KEY (slug),
  KEY idx_kennzahlen_bereich (bereich, sortierung)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS regionaldaten (
  ags           VARCHAR(8)     NOT NULL,
  kennzahl      VARCHAR(60)    NOT NULL,
  zeitpunkt     DATE           NOT NULL,
  wert          DECIMAL(16,4)  NULL,
  wert_status   CHAR(1)        NULL,
  quelle_id     INT            NULL,
  abgerufen_am  DATETIME       NOT NULL,
  PRIMARY KEY (ags, kennzahl, zeitpunkt),
  KEY idx_regionaldaten_kennzahl_zeit (kennzahl, zeitpunkt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS plz_gemeinden (
  plz   CHAR(5)    NOT NULL,
  ags   VARCHAR(8) NOT NULL,
  PRIMARY KEY (plz, ags),
  KEY idx_plz_ags (ags)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

ALTER TABLE wahlen
  ADD COLUMN IF NOT EXISTS ebene ENUM('kreis','gemeinde') NOT NULL DEFAULT 'kreis' AFTER ags,
  ADD INDEX IF NOT EXISTS idx_wahlen_ebene_typ_jahr (ebene, typ, election_year);

-- Quellen des Atlas. Lizenzen aus den Angaben der Anbieter (Stand 02.12.2026);
-- die Zeilen, die noch keinen Import haben, bleiben ohne last_success und
-- stehen in /api/stand als 'unbekannt', nicht als veraltet.
INSERT INTO data_sources
  (slug, name, name_de, provider, url, api_endpoint, license, license_url, area, note_de, note_en, update_freq, stale_after_hours)
VALUES
  ('bkg-vg250', 'Administrative areas VG250', 'Verwaltungsgebiete VG250',
   'Bundesamt für Kartographie und Geodäsie',
   'https://gdz.bkg.bund.de/index.php/default/open-data/verwaltungsgebiete-1-250-000-stand-01-01-vg250-01-01.html',
   'https://daten.gdz.bkg.bund.de/produkte/vg/vg250_ebenen_0101/aktuell/',
   'dl-de/by-2-0', 'https://www.govdata.de/dl-de/by-2-0', 'regional',
   'Grenzen, Namen, Fläche und Einwohnerzahl aller Gemeinden, Kreise und Länder, Gebietsstand 1. Januar.',
   'Boundaries, names, area and population of all municipalities, districts and states as of 1 January.',
   'yearly', NULL),
  ('regionalstatistik', 'Regional Database Germany', 'Regionaldatenbank Deutschland',
   'Statistische Ämter des Bundes und der Länder',
   'https://www.regionalstatistik.de/', 'https://www.regionalstatistik.de/genesisws/rest/2020/',
   'dl-de/by-2-0', 'https://www.govdata.de/dl-de/by-2-0', 'regional',
   'Amtliche Statistik für Kreise und Gemeinden: Bevölkerung, Beschäftigte, Gemeindefinanzen und mehr.',
   'Official statistics for districts and municipalities: population, employment, municipal finances and more.',
   'monthly', NULL),
  ('ba-statistik', 'Federal Employment Agency statistics', 'Statistik der Bundesagentur für Arbeit',
   'Bundesagentur für Arbeit',
   'https://statistik.arbeitsagentur.de/', 'https://statistik.arbeitsagentur.de/DE/Statischer-Content/Service/API/API-ALO.html',
   'Nutzungsbedingungen BA', 'https://statistik.arbeitsagentur.de/DE/Navigation/Footer/Nutzungsbedingungen-Nav.html', 'regional',
   'Arbeitslose und Arbeitslosenquote je Kreis, monatlich.',
   'Unemployed persons and unemployment rate per district, monthly.',
   'monthly', NULL),
  ('sig-gr-pendler', 'Cross-border commuters Greater Region', 'Grenzgänger Großregion',
   'SIG-GR / IBA-OIE',
   'https://data.public.lu/en/datasets/commuters-from-france-to-saarland-2011-2019/', NULL,
   'CC BY 4.0', 'https://creativecommons.org/licenses/by/4.0/', 'regional',
   'Grenzgänger aus Frankreich nach Arbeitsort im Saarland, je Kreis, 2011 bis 2019. Daten der Bundesagentur für Arbeit, berechnet von IBA-OIE.',
   'Cross-border commuters from France by place of work in Saarland, per district, 2011 to 2019. Data by the Federal Employment Agency, calculated by IBA-OIE.',
   'yearly', NULL),
  ('mastr', 'Core Energy Market Data Register', 'Marktstammdatenregister',
   'Bundesnetzagentur',
   'https://www.marktstammdatenregister.de/MaStR', 'https://www.marktstammdatenregister.de/MaStR/Datendownload',
   'dl-de/by-2-0', 'https://www.govdata.de/dl-de/by-2-0', 'regional',
   'Jede Solar-, Wind- und Speicheranlage mit Leistung, Inbetriebnahme und Gemeinde.',
   'Every solar, wind and storage unit with capacity, commissioning date and municipality.',
   'monthly', NULL),
  ('wahlleitung-sl', 'Saarland state returning officer', 'Landeswahlleitung Saarland',
   'Landeswahlleiterin des Saarlandes',
   'https://wahlergebnis.saarland.de/', 'https://wahlergebnis.saarland.de/LTW/KERG_SAARLAND.csv',
   'Amtliche Wahlergebnisse', 'https://wahlergebnis.saarland.de/', 'regional',
   'Amtliche Ergebnisse der Landtagswahlen im Saarland je Kreis und Gemeinde.',
   'Official results of Saarland state elections per district and municipality.',
   'manual', NULL)
ON DUPLICATE KEY UPDATE slug = slug;

-- Kennzahlen der ersten Stufe. Werte kommen aus import_regionen.py (einwohner,
-- flaeche aus VG250) und spaeter aus import_regionalstatistik.py und
-- import_ba_arbeitsmarkt.py. Eine Kennzahl ohne Werte zeigt die App nicht.
INSERT INTO kennzahlen
  (slug, name_de, name_en, einheit, dezimalen, takt, ebene_min, bereich, quelle_slug, beschreibung_de, beschreibung_en, sortierung)
VALUES
  ('einwohner', 'Einwohner', 'Population', 'Personen', 0, 'jahr', 'gemeinde', 'bevoelkerung', 'bkg-vg250',
   'Bevölkerung am 31. Dezember nach der Fortschreibung der amtlichen Statistik.',
   'Population on 31 December according to official population updates.', 10),
  ('einwohner_je_km2', 'Einwohner je km²', 'Population per km²', 'Einw./km²', 0, 'jahr', 'gemeinde', 'bevoelkerung', 'bkg-vg250',
   'Bevölkerung geteilt durch die Gemeindefläche.',
   'Population divided by municipal area.', 20),
  ('flaeche_km2', 'Fläche', 'Area', 'km²', 1, 'stichtag', 'gemeinde', 'bevoelkerung', 'bkg-vg250',
   'Gemeindefläche nach dem amtlichen Gebietsstand.',
   'Municipal area according to the official territorial status.', 30),
  ('arbeitslosenquote', 'Arbeitslosenquote', 'Unemployment rate', '%', 1, 'monat', 'kreis', 'arbeit', 'ba-statistik',
   'Arbeitslose in Prozent aller zivilen Erwerbspersonen, Monatswert.',
   'Unemployed persons as a percentage of the civilian labour force, monthly.', 10),
  ('arbeitslose', 'Arbeitslose', 'Unemployed persons', 'Personen', 0, 'monat', 'kreis', 'arbeit', 'ba-statistik',
   'Registrierte Arbeitslose am Monatsende.',
   'Registered unemployed persons at the end of the month.', 20),
  ('beschaeftigte_ao', 'Beschäftigte am Arbeitsort', 'Employees at place of work', 'Personen', 0, 'jahr', 'gemeinde', 'arbeit', 'regionalstatistik',
   'Sozialversicherungspflichtig Beschäftigte am Arbeitsort, 30. Juni.',
   'Employees subject to social insurance at their place of work, 30 June.', 30),
  ('beschaeftigte_industrie_ao', 'Industriebeschäftigte am Arbeitsort', 'Manufacturing employees at place of work', 'Personen', 0, 'jahr', 'kreis', 'arbeit', 'regionalstatistik',
   'Sozialversicherungspflichtig Beschäftigte im Verarbeitenden Gewerbe am Arbeitsort, 30. Juni.',
   'Employees subject to social insurance in manufacturing at their place of work, 30 June.', 40),
  ('grenzgaenger_fr', 'Grenzgänger aus Frankreich', 'Cross-border commuters from France', 'Personen', 0, 'jahr', 'kreis', 'pendler', 'sig-gr-pendler',
   'Beschäftigte mit Wohnort in Frankreich und Arbeitsort im Kreis, 30. Juni.',
   'Employees living in France and working in the district, 30 June.', 10)
ON DUPLICATE KEY UPDATE slug = slug;
