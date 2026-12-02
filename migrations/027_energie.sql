-- 027: Energie im Gemeindeatlas (Phase 2.2)
--
-- Installierte Leistung aus dem Marktstammdatenregister (data_sources 'mastr',
-- seit Migration 025), gerechnet in scripts/import_mastr.py: Summe der
-- Bruttoleistung aller Einheiten, die am 31.12. in Betrieb oder nur
-- voruebergehend stillgelegt waren. Kreis und Land als Summe der Gemeinden.

INSERT INTO kennzahlen
  (slug, name_de, name_en, einheit, dezimalen, takt, ebene_min, bereich, quelle_slug, beschreibung_de, beschreibung_en, sortierung)
VALUES
  ('solar_w_je_ew', 'Solarleistung je Einwohner', 'Solar capacity per inhabitant', 'W', 0, 'jahr', 'gemeinde', 'energie', 'mastr',
   'Installierte Bruttoleistung aller Solaranlagen am 31. Dezember in Watt, geteilt durch die Einwohner. Zum Vergleich: ein Balkonkraftwerk hat 800 W.',
   'Installed gross capacity of all solar installations on 31 December in watts, divided by the population. For comparison: a balcony solar unit has 800 W.', 10),
  ('solar_mw', 'Solarleistung', 'Solar capacity', 'MW', 1, 'jahr', 'gemeinde', 'energie', 'mastr',
   'Installierte Bruttoleistung aller Solaranlagen am 31. Dezember: Dächer, Freiflächen und Balkonkraftwerke.',
   'Installed gross capacity of all solar installations on 31 December: rooftops, ground-mounted and balcony units.', 20),
  ('wind_mw', 'Windleistung', 'Wind capacity', 'MW', 1, 'jahr', 'gemeinde', 'energie', 'mastr',
   'Installierte Bruttoleistung aller Windenergieanlagen an Land am 31. Dezember.',
   'Installed gross capacity of all onshore wind turbines on 31 December.', 30),
  ('speicher_mw', 'Batteriespeicher', 'Battery storage', 'MW', 1, 'jahr', 'gemeinde', 'energie', 'mastr',
   'Leistung aller Stromspeicher am 31. Dezember, vom Heimspeicher bis zum Großspeicher.',
   'Power rating of all electricity storage units on 31 December, from home batteries to grid-scale storage.', 40),
  ('balkonkraftwerke', 'Balkonkraftwerke', 'Balcony solar units', 'Anlagen', 0, 'jahr', 'gemeinde', 'energie', 'mastr',
   'Zahl der angemeldeten steckerfertigen Solaranlagen am 31. Dezember. Nicht angemeldete Geräte fehlen.',
   'Number of registered plug-in solar units on 31 December. Unregistered devices are missing.', 50)
ON DUPLICATE KEY UPDATE slug = slug;
