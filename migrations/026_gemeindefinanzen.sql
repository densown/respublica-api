-- 026: Gemeindefinanzen im Gemeindeatlas (Phase 2.1)
--
-- Zwei Kennzahlen aus der Regionaldatenbank, Tabelle 71327-Z-05, gerechnet in
-- scripts/import_gemeindefinanzen.py. Kreis und Land sind die Summe der
-- Gemeinden geteilt durch deren Einwohner, also ohne die Schulden der Kreise
-- und des Regionalverbands selbst. Stichtag 31.12., Einwohner am 30.06.

INSERT INTO kennzahlen
  (slug, name_de, name_en, einheit, dezimalen, takt, ebene_min, bereich, quelle_slug, beschreibung_de, beschreibung_en, sortierung)
VALUES
  ('schulden_je_ew', 'Schulden je Einwohner', 'Debt per inhabitant', '€', 0, 'jahr', 'gemeinde', 'finanzen', 'regionalstatistik',
   'Schulden des Gemeindehaushalts (Kernhaushalt) bei Banken und anderen privaten Gläubigern am 31. Dezember, geteilt durch die Einwohner am 30. Juni. Ohne Schulden des Kreises, des Regionalverbands und der Eigenbetriebe.',
   'Debt of the municipal core budget owed to banks and other private creditors on 31 December, divided by the population on 30 June. Excludes debt of the district, the regional association and municipal enterprises.', 10),
  ('kassenkredite_je_ew', 'Kassenkredite je Einwohner', 'Cash credits per inhabitant', '€', 0, 'jahr', 'gemeinde', 'finanzen', 'regionalstatistik',
   'Kassenkredite des Gemeindehaushalts am 31. Dezember je Einwohner. Kassenkredite sind kurzfristige Kredite für laufende Ausgaben, gedacht wie ein Dispo; hohe Bestände zeigen, dass eine Gemeinde ihre laufenden Kosten nicht decken kann.',
   'Cash credits of the municipal core budget on 31 December per inhabitant. Cash credits are short-term loans for current spending, like an overdraft; high levels show that a municipality cannot cover its running costs.', 20)
ON DUPLICATE KEY UPDATE slug = slug;
