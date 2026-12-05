-- 028: Pendler im Gemeindeatlas (Phase 2.3)
--
-- Sozialversicherungspflichtig Beschaeftigte am 30. Juni aus der
-- Regionaldatenbank (Statistik der BA), geholt von
-- scripts/import_regionalstatistik.py (config/regionalstatistik.json):
-- 13111-08-02-5-B fuer Gemeinden (ueber Gemeindegrenzen), 13111-09-01-4-B
-- fuer Kreise (ueber Kreisgrenzen), 13111-10-01-4-B fuer das Land (ueber
-- Landesgrenzen). Die Quoten rechnet derselbe Lauf ('abgeleitet').
-- Pendler zaehlen also immer ueber die Grenze des jeweiligen Gebiets.

INSERT INTO kennzahlen
  (slug, name_de, name_en, einheit, dezimalen, takt, ebene_min, bereich, quelle_slug, beschreibung_de, beschreibung_en, sortierung)
VALUES
  ('auspendlerquote', 'Auspendlerquote', 'Out-commuter rate', '%', 1, 'jahr', 'gemeinde', 'pendler', 'regionalstatistik',
   'Anteil der sozialversicherungspflichtig Beschäftigten mit Wohnort im Gebiet, die außerhalb arbeiten, am 30. Juni. Gemeinden zählen über die Gemeindegrenze, Kreise über die Kreisgrenze, das Land über die Landesgrenze. Beamte und Selbständige fehlen.',
   'Share of employees subject to social insurance who live in the area but work outside it, on 30 June. Municipalities count across the municipal boundary, districts across the district boundary, the state across the state border. Civil servants and the self-employed are not included.', 10),
  ('einpendlerquote', 'Einpendlerquote', 'In-commuter rate', '%', 1, 'jahr', 'gemeinde', 'pendler', 'regionalstatistik',
   'Anteil der sozialversicherungspflichtig Beschäftigten mit Arbeitsplatz im Gebiet, die von außerhalb kommen, am 30. Juni.',
   'Share of employees subject to social insurance who work in the area but live outside it, on 30 June.', 20),
  ('pendlersaldo', 'Pendlersaldo', 'Net commuting', 'Personen', 0, 'jahr', 'gemeinde', 'pendler', 'regionalstatistik',
   'Einpendler minus Auspendler am 30. Juni. Positiv: mehr Menschen kommen zum Arbeiten her, als zum Arbeiten wegfahren.',
   'In-commuters minus out-commuters on 30 June. Positive: more people come here to work than leave to work elsewhere.', 30),
  ('einpendler', 'Einpendler', 'In-commuters', 'Personen', 0, 'jahr', 'gemeinde', 'pendler', 'regionalstatistik',
   'Sozialversicherungspflichtig Beschäftigte, die im Gebiet arbeiten und außerhalb wohnen, am 30. Juni. Pendler aus dem Ausland zählen mit.',
   'Employees subject to social insurance who work in the area and live outside it, on 30 June. Commuters from abroad are included.', 40),
  ('auspendler', 'Auspendler', 'Out-commuters', 'Personen', 0, 'jahr', 'gemeinde', 'pendler', 'regionalstatistik',
   'Sozialversicherungspflichtig Beschäftigte, die im Gebiet wohnen und außerhalb arbeiten, am 30. Juni. Wer ins Ausland pendelt, fehlt.',
   'Employees subject to social insurance who live in the area and work outside it, on 30 June. People commuting abroad are missing.', 50),
  ('beschaeftigte_wo', 'Beschäftigte am Wohnort', 'Employees at place of residence', 'Personen', 0, 'jahr', 'gemeinde', 'arbeit', 'regionalstatistik',
   'Sozialversicherungspflichtig Beschäftigte, die im Gebiet wohnen, egal wo sie arbeiten, am 30. Juni.',
   'Employees subject to social insurance who live in the area, wherever they work, on 30 June.', 35)
ON DUPLICATE KEY UPDATE slug = slug;

-- Grenzgaenger aus Frankreich (seit 025, noch ohne Werte) ans Ende des Bereichs
UPDATE kennzahlen SET sortierung = 60 WHERE slug = 'grenzgaenger_fr';
