# Server-Dokumentation – respublica_gesetze

## 1. Übersicht

Express-API (Port aus `.env`, auf diesem Server: **3002**), Cron-Skripte unter `scripts/`, MariaDB-Datenbank **`respublica_gesetze`**. Produktivbetrieb API: **PM2**, Prozessname **`api`**, Einstieg `/root/apps/gesetze/api/index.js` (Bootstrap: Middleware, Router-Mounts, Error-Handler).

### API-Dateistruktur (Phase 2 C2)

| Pfad | Inhalt |
|------|--------|
| `api/index.js` | Bootstrap: CORS, JSON, Router-Mounts, `listen` |
| `api/lib/db.js` | `getPool()`, `DB_NAME` |
| `api/lib/errors.js` | `asyncHandler`, `notFoundHandler`, `errorHandler` |
| `api/lib/helpers.js` | Geteilte Helfer (`formatDate`, …) |
| `api/routes/gesetze.js` | `/api/gesetze*` |
| `api/routes/bundestag.js` | `/api/bundestag*`, `/api/abgeordnete*`, `/api/abstimmungen*` |
| `api/routes/urteile.js` | `/api/urteile*` |
| `api/routes/eu.js` | `/api/eu-recht*`, `/api/eu-urteile*` |
| `api/routes/lobby.js` | `/api/lobbyregister*`, `/api/lobby-projects*` |
| `api/routes/wahlen.js` | `/api/wahlen*` |
| `api/routes/world.js` | `/api/world*` |
| `api/routes/quellen.js` | `/api/quellen*`, `/api/stand` |
| `api/routes/ep.js` | `/api/ep*` (EU-Parlament) |
| `api/routes/strom.js` | `/api/strom*` (Strompreise) |
| `api/routes/regional.js` | `/api/regionen*`, `/api/regional/*` (Gemeindeatlas: Gebiete, Kennzahlen, Werte) |
| `api/lib/quellen.js` | Frische einer Quelle (aktuell, veraltet, unbekannt) |

Alle Router werden per `app.use("/api", router)` gemountet; Routen definieren Pfade ohne `/api`-Prefix.

## 2. Umgebung

- Konfiguration: `.env` im Projektroot (`DB_HOST`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `PORT`, SMTP, optional KI-Keys).
- API-Start: `pm2 restart api` (Logs: `/root/.pm2/logs/api-*.log`).

## 3. Datenbank `respublica_gesetze`

### Alle Tabellen (aus `SHOW TABLES`)

| Tabelle | Zeilen (Stand 7. April 2026) |
|---------|------------------------------|
| `abgeordnete` | 629 |
| `abstimmungen` | 276 |
| `abstimmung_details` | neu (Migration 019: Beschreibung, Links und Ergebnis je Abstimmung, aus `fetch_abstimmungen.py`; Migration 020: Kurztext DE/EN aus `kurztexte_abstimmungen.py`, `kurztext_hash` = SHA1 der Beschreibung, aus der er entstand) |
| `aenderungen` | 262 |
| `eu_rechtsakte` | 591 |
| `eu_rechtsakt_gesetze` | 6 |
| `eu_urteile` | 347 |
| `eu_urteil_rechtsakte` | 0 |
| `gesetze` | 229 |
| `gesetze_sync_log` | neu (Sync-Log fuer `gii_sync.py`) |
| `lobbyregister` | neu (Befüllung via Script/Cron) |
| `lobby_regulatory_projects` | neu (Regelungsvorhaben pro Lobbyeintrag) |
| `urteile` | 578 |
| `urteil_gesetze` | 866 |
| `votes` | neu (Einzelstimmen pro `poll_id`/`mandate_id`) |
| `wahlen` | 49 857 |
| `world_indicators` | 249 781 |
| `world_indicator_meta` | 51 |

Kernzählen (wie Monitoring-Query):

| Kennzahl | Anzahl |
|----------|--------|
| Gesetze (`gesetze`) | 229 |
| Änderungen (`aenderungen`) | 262 |
| Urteile (`urteile`) | 578 |
| EU-Urteile (`eu_urteile`) | 347 |
| EU-Rechtsakte (`eu_rechtsakte`) | 591 |
| Abgeordnete (`abgeordnete`) | 629 |
| Abstimmungen (`abstimmungen`) | 276 |

### Tabelle `gesetze` (Metadaten gesetze-im-internet.de)

Zusätzliche Spalten (Migration `migrations/005_gii_gesetze.sql`): u. a. `titel_offiziell`, `amtliche_abkuerzung`, `ausfertigung_datum`, `fundstelle_periodikum`, `fundstelle_zitstelle`, `letzter_stand`, `gii_slug`, `gii_doknr`, `gii_builddate`, `gii_last_synced`, `status`. Manuelle BJNR-zu-Kuerzel-Zuordnung: `scripts/gesetze_mapping_overrides.json`.

**Backup vor Schema-Aenderungen:** z. B. `mysqldump -uroot --socket=/var/run/mysqld/mysqld.sock respublica_gesetze gesetze > /root/backup/respublica_gesetze_gesetze_YYYY-MM-DD.sql`

Zusätzliche GII-Migrationen: `migrations/006_gii_titel_text.sql` (`titel_offiziell` TEXT), `migrations/007_gii_fundstelle_widen.sql` (längere Fundstellen-Felder). Täglicher Cron nutzt `.venv/bin/python3` (siehe `config/gesetze-gii-sync.cron.fragment`).

### Tabelle `abgeordnete`

Bundestagsabgeordnete (21. Wahlperiode), befüllt per `scripts/fetch_abgeordnete.py` aus der Abgeordnetenwatch API v2.

| Spalte         | Bedeutung |
|----------------|-----------|
| `id`           | Interner Primärschlüssel (AUTO_INCREMENT) |
| `aw_id`        | Eindeutige Mandats-ID von Abgeordnetenwatch (Candidacy/Mandate) |
| `politiker_id` | Abgeordnetenwatch Politiker-ID |
| `vorname`      | Vorname |
| `nachname`     | Nachname |
| `name`         | Anzeigename / Label aus der API |
| `fraktion`     | Fraktionsbezeichnung (gekürzt ohne „(Bundestag …)“-Suffix); nach einem Wechsel die aktuelle |
| `wahlkreis`    | Wahlkreis-Label aus der API |
| `wahlkreis_nr` | Wahlkreisnummer (falls in der Response vorhanden oder aus dem Label ableitbar) |
| `listenplatz`  | Listenplatz |
| `mandat_von`   | Mandatsbeginn, nur wenn abweichend vom Beginn der Wahlperiode (Nachrücker); Migration 019 |
| `mandat_bis`   | Mandatsende, nur wenn vor dem Ende der Wahlperiode (Verzicht, Tod); Migration 019 |
| `profil_url`   | Profil-URL auf abgeordnetenwatch.de |
| `foto_url`     | Reserviert für späteren Foto-Import |
| `created_at`   | Anlagezeitpunkt |
| `updated_at`   | Letzte Aktualisierung |

DDL: `migrations/002_abgeordnete.sql`, Mandatsdauer `migrations/019_abstimmung_details.sql`. Täglich aktualisiert (Cron 05:55).

## 4. HTTP-API

Alle Routen sind **GET**-Endpunkte in `api/routes/*.js`; keine `POST`/`PUT`/`DELETE`-Routen. DB-Zugriff über `api/lib/db.js` (`getPool`).

Fehlerbehandlung zentral über `api/lib/errors.js` (Refactoring Phase 2, C1): jeder async Handler ist in `asyncHandler` gewickelt, unbekannte Routen liefern JSON-404 (`{"error":"Nicht gefunden"}`), Fehler landen in der zentralen Error-Middleware (Log mit Methode+URL, generischer 500 `{"error":"Datenbankfehler"}`). 400er-Validierungen bleiben in den Handlern. Verifikation per Response-Snapshot: `scripts/api_snapshot.sh <out-dir>` curlt alle Routen (Happy Path + Invalid-Cases) und legt Body+HTTP-Code als Dateien ab — zwei Läufe vor/nach einer Änderung per `diff -r` vergleichen.

| Methode | Pfad | Kurzbeschreibung |
|---------|------|------------------|
| GET | `/api/gesetze` | Liste Gesetzesänderungen (ohne Diff), inkl. GII-Felder `titel`, `amtliche_abkuerzung`, `ausfertigung_datum`, … |
| GET | `/api/gesetze/stats` | Zähler Gesetze / Änderungen |
| GET | `/api/gesetze/:id` | Einzeländerung inkl. Diff und GII-Metadaten (`letzter_stand`, …) |
| GET | `/api/abstimmungen/latest` | Neueste namentliche Abstimmungen (limit query) |
| GET | `/api/abstimmungen/:poll_id` | Abstimmung nach poll_id |
| GET | `/api/bundestag/sitzverteilung` | Feste Sitzverteilung WP21 |
| GET | `/api/bundestag/abgeordnete` | Alle Abgeordneten |
| GET | `/api/bundestag/abgeordnete/:id` | Ein Abgeordneter (`aw_id`) |
| GET | `/api/bundestag/abstimmungen` | Alle Abstimmungen, neueste zuerst, mit `ergebnis` (Summen), `fraktionen` (Ja, Nein, Enthalten, Abwesend je Fraktion), `angenommen`, `kurztext`, `kurztext_en` |
| GET | `/api/bundestag/abstimmungen/:pollId` | Abstimmung nach pollId, mit `intro` (Absätze durch Leerzeile), `links` (`titel`, `url`, `dokument`), `quelle_url` und `angenommen` (mehr Ja als Nein; der Text der Quelle zählt nur bei verfehlter qualifizierter Mehrheit oder solange Stimmen fehlen, dann `null` wenn unklar), `kurztext` und `kurztext_en` (automatisch, `null` solange keiner zur aktuellen Beschreibung passt) |
| GET | `/api/bundestag/poll-votes/:poll_id` | Einzelstimmen einer Abstimmung (`mandate_id` → `vote`, `fraction_label` zum Zeitpunkt der Abstimmung) |
| GET | `/api/abgeordnete` | Heutige Abgeordnete (id, aw_id, Name, Fraktion, Wahlkreis, Foto, Profil, `mandat_von`, `mandat_bis`); `?alle=1` auch Ausgeschiedene |
| GET | `/api/abgeordnete/:aw_id/votes` | Abstimmungshistorie eines Abgeordneten, mit `fraktion` (zum Zeitpunkt der Abstimmung) und `fraktion_vote` (Mehrheit dieser Fraktion, `null` bei Fraktionslosen) |
| GET | `/api/abgeordnete/:aw_id/themen` | Bilanz und Themenprofil eines Abgeordneten (Person mit `mandat_von`, `mandat_bis`) |
| GET | `/api/urteile` | Urteile Liste |
| GET | `/api/urteile/:id` | Urteil Detail |
| GET | `/api/eu-recht/stats` | Statistik EU-Rechtsakte |
| GET | `/api/eu-recht` | EU-Rechtsakte Liste |
| GET | `/api/eu-recht/:id` | EU-Rechtsakt Detail |
| GET | `/api/eu-urteile/stats` | Statistik EU-Urteile |
| GET | `/api/eu-urteile` | EU-Urteile Liste |
| GET | `/api/eu-urteile/:id` | EU-Urteil Detail |
| GET | `/api/lobbyregister` | Lobby-Liste mit Pagination, Suche und Sortierung |
| GET | `/api/lobbyregister/stats` | Lobby-Statistiken inkl. Top-10 nach Ausgaben |
| GET | `/api/lobbyregister/by-field` | Aggregierte Lobby-Ausgaben pro Interessensgebiet (Top 15) |
| GET | `/api/lobbyregister/by-city` | Aggregierte Lobby-Kennzahlen pro Stadt (Top 50, nur aktiv) |
| GET | `/api/lobbyregister/by-time` | Registrierungen pro Monat inkl. kumulierter Summe |
| GET | `/api/lobbyregister/:register_number/projects` | Alle Gesetzesprojekte eines Lobbyeintrags (`lobby_regulatory_projects`) |
| GET | `/api/lobbyregister/:register_number` | Lobby-Detail inkl. Tätigkeitsbeschreibung |
| GET | `/api/lobby-projects/by-law` | Lobbyisten zu einem Gesetz (Suche via `q`, Top 20 nach Ausgaben) |
| GET | `/api/lobby-projects/stats` | Top 10 meistkommentierte Gesetzesprojekte inkl. Lobbybudget |
| GET | `/api/wahlen/types` | Wahlen-Typen |
| GET | `/api/wahlen/years` | Jahre (`typ`, optional `ebene`) |
| GET | `/api/wahlen/states` | Bundesländer |
| GET | `/api/wahlen/map` | Kartendaten je Kreis; `ebene=gemeinde` und `land=NN` für die Gemeindekarte eines Landes (seit 025; ohne `ebene` wie bisher nur Kreise) |
| GET | `/api/wahlen/timeseries` | Zeitreihen |
| GET | `/api/wahlen/compare` | Vergleich |
| GET | `/api/wahlen/scatter` | Scatter |
| GET | `/api/wahlen/ranking` | Ranking |
| GET | `/api/wahlen/gesamt` | Gesamtergebnis einer Wahl aus den Kreisen, nach gültigen Stimmen gewichtet (`typ`, `year`, optional `state`) |
| GET | `/api/wahlen/change` | Wechsel |
| GET | `/api/wahlen/national-average` | Bundesdurchschnitt |
| GET | `/api/wahlen/stats` | Statistik |
| GET | `/api/wahlen/region/:ags` | Region nach AGS: fünf Stellen Kreis, acht Stellen Gemeinde |
| GET | `/api/regionen` | Gebiete eines Landes (`land` zweistellig, `ebene` land, kreis oder gemeinde), nur gültige |
| GET | `/api/regionen/suche` | Suche nach Name (Wortanfang zuerst) oder PLZ (`q`, optional `land`, `limit`) |
| GET | `/api/regionen/:ags` | Steckbrief: Stammdaten, übergeordnete Gebiete, Nachbarn im Kreis, PLZ, jede aktive Kennzahl mit letztem Wert, Vorwert, Landesmittel, Rang und Quelle (`lang`) |
| GET | `/api/regional/kennzahlen` | Katalog der Kennzahlen mit Werten (optional `land`), mit Spanne der Zeitpunkte und Quelle |
| GET | `/api/regional/karte` | Wert je Gebiet (`kennzahl`, `land`, `ebene` kreis oder gemeinde, optional `zeitpunkt`), mit Skala (Min, Max, Quintile, Mittel) und allen Zeitpunkten für den Zeitschieber |
| GET | `/api/regional/reihe` | Zeitreihen von bis zu vier Gebieten (`kennzahl`, `ags` kommagetrennt) |
| GET | `/api/quellen` | Quellenregister aus `data_sources`: Name, Herausgeber, Link, Lizenz, Takt, letzter Abruf, Zustand (`aktuell`, `veraltet`, `unbekannt`, `ohne_takt`). Optional `bereich=europa`, `lang=de` oder `en` (Default `de`). Fünf Minuten gepuffert |
| GET | `/api/quellen/:slug` | Eine Quelle |
| GET | `/api/stand` | Kurzfassung für Stand-Stempel und Brain: Zustand je Quelle, Liste `veraltet`. Grenze ist `stale_after_hours`, sonst Vorgabe nach `update_freq` (`api/lib/quellen.js`) |
| GET | `/api/ep/stand` | EU-Parlament: Zahl der Abstimmungen, letzte Abstimmung, Abgeordnete, Stand der Quelle |
| GET | `/api/ep/abstimmungen` | Hauptabstimmungen, neueste zuerst. `limit` (höchstens 50), `offset`, `q`, `ergebnis`, `art`, `knapp=1`, `lang`. Mit Stimmen gesamt und der deutschen Abgeordneten. Jede Antwort unter `/api/ep/*` trägt `quelle` (ODbL-Namensnennung) und `stand` |
| GET | `/api/ep/abstimmungen/:id` | Eine Abstimmung: Stimmen je Fraktion und je Land, Einzelstimmen der deutschen Abgeordneten, weitere Abstimmungen zum selben Verfahren |
| GET | `/api/ep/abgeordnete` | Abgeordnete im Amt eines Landes (`land`, Default `DEU`) mit Bilanz und Teilnahme |
| GET | `/api/ep/abgeordnete/:id` | Profil: Bilanz, Teilnahme, Anteil der Stimmen mit der eigenen Fraktion, letzte Abstimmungen (`limit`, `offset`) |
| GET | `/api/ep/land/:code` | Ein Land im Parlament: Sitze, Fraktionen, jüngste Hauptabstimmungen mit den Stimmen des Landes (`limit`, 1 bis 20) |
| GET | `/api/strom/tag` | Stundenpreise aller Zonen für einen Liefertag (`datum`, Default jüngster Tag), mit Tagesmittel, Min, Max, Vortag und Platz auf der Kachelkarte. `einheit` ist immer `EUR/MWh` (Börsenpreis ohne Steuern und Netzentgelte), Marktzeit Europe/Berlin |
| GET | `/api/strom/zone/:code` | Tageswerte einer Zone (`tage`, 7 bis 400, Default 90) |
| GET | `/api/strom/verlauf` | Tagesmittel von bis zu vier Zonen auf einer Achse (`zonen`, `tage`), für den Ländervergleich |
| GET | `/api/strom/kennzahlen` | Vorberechnet aus `schnappschuesse`: negative Stunden je Zone im laufenden Jahr, Anteil der Stunden mit gleichem Preis in DE-LU, FR, NL, BE, AT, Tagesberichte der letzten drei Liefertage |
| GET | `/api/world/categories` | Indikator-Kategorien (`data_indicators` + `world_indicator_meta` für Anzeige-Texte; optional `lang=de` oder `lang=en`, Default `en`) |
| GET | `/api/world/indicators` | Indikatoren (wie oben) |
| GET | `/api/world/map` | Weltkarte (`data_values` + `data_indicators`; Länder-/Aggregat-Felder wie zuvor aus `world_indicators` pro Zeile) |
| GET | `/api/world/country/:code` | Land (Werte aus `data_values`; Kopfzeile wie zuvor erste Zeile aus `world_indicators`) |
| GET | `/api/world/timeseries` | Zeitreihe (`data_values`) |
| GET | `/api/world/steckbrief/:code` | Acht Kennzahlen eines Landes mit jüngstem Wert, Reihe seit 2000 und Quelle, für die Länderseiten |
| GET | `/api/world/compare` | Vergleich (`data_values` + `world_indicators` für `country_name` pro Jahr) |
| GET | `/api/world/ranking` | Ranking (`data_values` + `world_indicators` für Namen) |
| GET | `/api/world/scatter` | Scatter (wie Ranking/Map) |
| GET | `/api/world/stats` | Statistik (`data_values`, `data_indicators`) |
| GET | `/api/world/sources` | Alle Zeilen aus `data_sources` mit `indicator_count` (distinct `data_indicators`), `value_count` = Zeilen in `data_values` über zugehörige Indikatoren plus Zeilen in `trade_flows_v2` mit gleicher `source_id` (für CEPII BACI); Feld `domain` u. a. `worldmap` für bekannte Slugs (`worldbank_wdi`, `vdem`, …, `cepii_baci_hs17`) |
| GET | `/api/world/trade/:iso3` | Handel Top 10 (`trade_flows_v2` + `data_countries`, `partner_name` lokalisiert via `lang=de|en` statt ISO3-Code); optional `?breakdown=sections` liefert zusätzlich `sections_export`/`sections_import`, optional `&partner=ISO3` filtert diese Sections auf ein Reporter-Partner-Landpaar |
| GET | `/api/world/trade/:iso3/timeseries` | Handels-Zeitreihe je Jahr (Exports/Imports aus `hs_section='TOTAL'`, Query `yearMin`, `yearMax`) |
| GET | `/api/bundestag/abstimmungen/:pollId/lobby` | Organisationen aus dem Lobbyregister, die ein Regelungsvorhaben mit einer Drucksache dieser Abstimmung angegeben haben. Brücke: Drucksachennummer aus `abstimmung_details.links` gegen `lobby_regulatory_projects.printing_number` (nur `issuer = 'BT'`). Sortiert nach Ausgaben, höchstens 200 |
| GET | `/api/urteile/by-gesetz-id?gesetz_id=…` | Urteile zu einem Gesetz (`gesetze.id`). Vergleicht `urteil_gesetze.gesetz_kuerzel` mit `amtliche_abkuerzung` und altem `kuerzel`, auch mit Klammerzusatz ("AO (Abgabenordnung)") und römischer SGB-Ziffer. Höchstens 100, neueste zuerst |
| GET | `/api/seiten/html?pfad=…` | index.html der App mit Titel, Beschreibung, JSON-LD und Kerntext für eine Einzelseite (`/bundestag/:pollId`, `/bundestag/abgeordnete/:awId`, `/gesetze/:id`). Für Suchmaschinen und Linkvorschauen; nginx fragt sie für diese Pfade ab und fällt bei Fehler auf die statische Datei zurück. Liest `DASHBOARD_INDEX` (Standard `/root/apps/dashboard/dist/index.html`), 503 wenn nicht lesbar, 404 wenn es die Nummer nicht gibt |
| GET | `/api/seiten/sitemap.xml` | Sitemap der App aus der Datenbank: feste Seiten, alle Abstimmungen, Abgeordnete der laufenden Periode, Gesetzesänderungen mit Zusammenfassung. Eine Stunde im Speicher gepuffert |

Hinweis: Die Tabellen `world_indicators` und `world_indicator_meta` bleiben als Referenz/Backup bestehen; die API liest Kennzahlen aus `data_values` / `data_indicators` / `trade_flows_v2`. Die Legacy-Tabelle `trade_flows` (v1) wurde am 11.06.2026 gedroppt (Backup: `/root/backups/gesetze/dropped_tables_20260611.sql.gz`). SQL-Vorbereitung: `sql/2026-05-04-worldmap-api-prep.sql` (Indikator `EN.ATM.CO2E.PC`, `data_update_log.context` als JSON, neue Datenquelle `cepii_baci_hs17`).

Hinweis News: Die News-Pipeline (`/api/news*`, `modules/newsFetcher.js`, `modules/newsSummarizer.js`, Tabelle `news_items`) wurde am 11.06.2026 vollständig entfernt (tot seit 17.04.2026, vom Dashboard nie genutzt). Finales Daten-Backup: `/root/backups/gesetze/news_items_final_20260611.sql.gz`.

## 5. Cronjobs (root, Stand 12. Juni 2026)

Alle Python-Jobs der Daily Pipeline (06:00–07:10) und `weekly_resummarize.sh` nutzen **`.venv/bin/python3`** (`/root/apps/gesetze/.venv`). Abhängigkeiten: `requirements.txt` (Haupt-venv), Geo-Stack separat in `requirements-geo.txt` → `scripts/venv-koeppen/`.

## DB-Performance-Hinweis

- Tabelle `abstimmungen`: zusätzlicher Index `idx_poll_id (poll_id)` für schnellere Detailabfragen und Join auf `votes`.

| Zeit (UTC) | Skript | Beschreibung |
|------------|--------|--------------|
| 04:00 | `gii_sync.py` | Metadaten von gesetze-im-internet.de (`gii-toc.xml`, `xml.zip`) nach `gesetze` (Vorschlag: `config/gesetze-gii-sync.cron.fragment` nach `/etc/cron.d/` kopieren) |
| 06:00 | `bundestag_gesetze_diffs.py` | Repo `kmein/gesetze`, Diffs letzte 24 h → JSON unter `data/diffs/` |
| 06:05 | `import_diffs_to_db.py` | Import Tages-JSON → `gesetze` / `aenderungen` |
| 05:10, 19:10 | `fetch_ep.py --schreiben` | Namentliche Hauptabstimmungen im EU-Parlament (10. Wahlperiode) aus dem CSV-Export von HowTheyVote.eu (ODbL) → `ep_abstimmungen`, `ep_stimmen`, `ep_abgeordnete`, `ep_fraktionen`. Endet sofort, wenn der Export unverändert ist. Schreibt nur bei bestandenen Prüfungen, protokolliert über `lib/quelle.py` in `data_update_log` (Fragment: `config/europa.cron.fragment`, erst nach Migrationen 022 und 023) |
| 05:25 | `uebersetze_ep_titel.py` | Deutsche Titel für `ep_abstimmungen` (Claude-CLI im Max-Plan, höchstens 4 Aufrufe mit je 40 Titeln; Prüfung auf gleiche Zahlen, Länge, Gedankenstrich; Fragment wie oben) |
| 12:35, 13:35, 15:05 | `fetch_strom.py --schreiben --morgen-noetig` | Day-Ahead-Strompreise von 15 Gebotszonen (energy-charts.info, CC BY 4.0) → `strom_preise`, Kennzahlen → `schnappschuesse`. Gilt erst als Erfolg, wenn die Preise für morgen da sind (Fragment: `config/europa.cron.fragment`, erst nach Migration 024 und einem Trockenlauf) |
| 02:40 | `fetch_strom.py --schreiben --tage 7` | Strompreise der letzten 7 Tage neu laden (Korrekturen der Quelle; Fragment wie oben) |
| 05:20 | `import_wahl_amtlich.py --auto --schreiben` | Amtliche Kreisergebnisse von Bundestags- und Europawahl → `wahlen`. Tut nur in den 90 Tagen nach einem Wahltermin aus `wahltermine` etwas; schreibt nur bei bestandenen Prüfungen, sonst `FEHLER` in `logs/wahl-amtlich.log` (Fragment: `config/wahl-amtlich.cron.fragment`) |
| 05:40 | `fetch_kleine_anfragen.py` | Antworten auf Kleine Anfragen aus dem DIP → `kleine_anfragen` (inkrementell nach `f.aktualisiert`, Volltext kommt etwa 5 Tage nach der Drucksache; Fragment: `config/kleine-anfragen.cron.fragment`, erst nach Migration 021) |
| 01:50, 05:50, 09:50, 13:50, 17:50, 21:50 | `summarize_kleine_anfragen.py` | Zusammenfassung DE/EN, Schlagzeile, geprüfte Kernzahlen, story_wert je Antwort, neueste zuerst, nur Antworten ab 1.9.2026 (`AB_DATUM`, `--ab`); Claude-CLI im Max-Plan, höchstens 4 Aufrufe je Lauf. Sechs Läufe bis der Rückstand seit September aufgeholt ist, danach drei (5,13,19). Fragment wie oben |
| Mo 06:05 | `wochenliste_kleine_anfragen.py` | Themenliste der Woche → `data/kleine-anfragen/woche-JJJJ-KWnn.md`, nur lesend (Fragment wie oben) |
| 05:55 | `fetch_abgeordnete.py` | Mandate WP 161 → `abgeordnete` (Nachrücker, Fraktionswechsel; `mandat_bis` für Ausgeschiedene per Einzelabruf, weil sie aus der Liste fallen; wiederholt bei 429; Fragment: `config/fetch-abgeordnete.cron.fragment`) |
| 06:10 | `fetch_abstimmungen.py` | Namentliche Abstimmungen WP 161 → `abstimmungen`, Beschreibung, Links und Ergebnis → `abstimmung_details` (wiederholt bei 429) |
| 06:12 | `fetch_votes.py` | Einzelstimmen nur für Abstimmungen ohne Einträge in `votes`; wartet, bis `fetch_abstimmungen.py` fertig ist, wiederholt bei 429 (`--all` lädt alle neu; Fragment: `config/fetch-votes.cron.fragment`) |
| 06:15 | `fetch_bgbl.py` | BGBl-Aktualitätendienst → `bgbl_referenz` an `aenderungen` |
| 06:20 | `fetch_lobbyregister.py` | Lobbyregister-Import (`sucheDetailJson`) → `lobbyregister` |
| 06:25 | `fetch_urteile.py` | RSS Bundesgerichte → `urteile` |
| 06:30 | `fetch_eu_recht.py` | EU-Rechtsakte SPARQL → `eu_rechtsakte` |
| 06:35 | `fetch_eu_urteile.py` | EU-Urteile (SPARQL/Scraping) → `eu_urteile` |
| 06:40 | `kurztexte_abstimmungen.py` | Zwei Sätze DE/EN je Abstimmung aus Titel und Beschreibung (Claude-CLI im Max-Plan, höchstens 20 je Lauf in 2 Stapeln, höchstens 4 CLI-Aufrufe; Prüfung auf Ergebnis, Wertung, Antragsteller und Zahlen; Fragment: `config/kurztexte-abstimmungen.cron.fragment`) |
| 06:45 | `match_abstimmungen.py` | Verknüpfung Abstimmungen mit `aenderungen` (DIP/API) |
| 06:50 | `match_lobby_gesetze.py` | Verknüpfung Lobbyregister ↔ `gesetze` |
| 06:55 | `match_urteile_gesetze.py` | Verknüpfung Urteile ↔ `gesetze` |
| 07:00 | `summarize_gesetze_resilient.py` | Groq-Zusammenfassungen für Änderungen (Retry + Backoff, per-Row-Commit) |
| 07:10 | `summarize_urteile.py` | Groq-Zusammenfassungen Urteile |
| 3. des Monats 05:40 | `import_regionalstatistik.py --land 10 --schreiben` | Kennzahlen der Regionaldatenbank (Bevölkerung und Beschäftigte am Arbeitsort je Gemeinde seit 2008, Industriebeschäftigte je Kreis, Ein- und Auspendler je Gemeinde, Kreis und Land mit Quoten) → `regionaldaten`, Tabellen aus `scripts/config/regionalstatistik.json`; schreibt nur bei bestandenen Prüfungen (Fragment: `config/regional.cron.fragment`, erst nach GENESIS-Kennung in `.env`, Katalogprüfung der Codes und einem Trockenlauf) |
| 3. des Monats 05:45 | `import_gemeindefinanzen.py --land 10 --schreiben` | Schulden und Kassenkredite je Einwohner (Regionaldatenbank 71327-Z-05, Gemeinden ab 2019, Kreis und Land als Summe der Gemeinden) → `regionaldaten`, Kennzahlen `schulden_je_ew`, `kassenkredite_je_ew`; schreibt nur bei bestandenen Prüfungen (Fragment: `config/regional.cron.fragment`) |
| 4. des Monats 03:30 | `import_mastr.py --land 10 --schreiben` | Solar-, Wind- und Speicherleistung je Gemeinde, Kreis und Land aus dem Marktstammdatenregister (Gesamtexport, ca. 3 GB) → `regionaldaten`, Kennzahlen `solar_mw`, `solar_w_je_ew`, `wind_mw`, `speicher_mw`, `balkonkraftwerke` je 31.12.; schreibt nur bei bestandenen Prüfungen (Fragment: `config/regional.cron.fragment`) |
| Mo 05:50 | `import_ba_arbeitsmarkt.py --land 10 --schreiben` | Arbeitslose und Arbeitslosenquote je Kreis und Land aus der BA-Statistik (Produkt 1596) → `regionaldaten`, Kennzahlen `arbeitslose`, `arbeitslosenquote`; schreibt nur bei bestandenen Prüfungen (Fragment: `config/regional.cron.fragment`, gleiche Datei wie Regionaldatenbank) |
| alle 6 h (:17) | `fetch_versammlungen_berlin.py` | Angezeigte Versammlungen Polizei Berlin → Rohdaten-Archiv `versammlungen_rohdaten` + `versammlungen` (Fragment: `config/versammlungen.cron.fragment`) |
| 06:45, 18:45 | `classify_versammlungen.py` | Themenkategorie für `versammlungen` (Claude CLI, max. 5 Aufrufe) |
| So 03:00 | `weekly_resummarize.sh` | Weekly Resummarize (Claude CLI, bilingual, Qualitätskorrektur) |
| 03:30 | `backup_gesetze_db.sh` | Tägliches `mysqldump`-Backup `respublica_gesetze` nach `/root/backups/gesetze/` (7 Tage Retention; `trade_flows_v2` sonntags separat, 28 Tage) |
| */5 | `pm2 jlist` | Schreibt `/root/apps/gesetze/data/pm2-status.json` |

Zusätzlich (nicht Gesetze-Repo): 03:00 `/srv/respublica/scripts/backup_wordpress.sh`.

Logrotation: `/etc/logrotate.d/respublica-gesetze` rotiert `logs/*.log` wöchentlich (4 Generationen, compress, copytruncate).

## 6. Skripte unter `scripts/` (Einzeiler)

### Gemeinsame Library `scripts/lib/`

Geteilte Infrastruktur für alle Pipeline-Skripte (Refactoring Phase 1, B1). Nutzung: `sys.path` muss `scripts/` enthalten, dann `from lib.db import get_db` etc.

| Datei | Inhalt |
|-------|--------|
| `lib/env.py` | `ROOT` (Projektroot) und `load_env()` (lädt `ROOT/.env`) |
| `lib/db.py` | `get_db(autocommit=True)` mit Unix-Socket-Fallback (Vorlage `gii_sync.py`), `with_connection()` Contextmanager |
| `lib/kleine_anfragen.py` | Textauswertung für den Tracker Kleine Anfragen: Fraktionskürzel, Vorbemerkung der Fragesteller erkennen, `zahl_belegt()` |
| `lib/log.py` | `get_logger(name)` (Datei `logs/{name}.log` + stdout), `acquire_lock(name)`/`release_lock(name)` (PID-File), `laeuft(name)` (hält ein anderer Prozess das Lock?), `install_signal_handlers(callback)` |
| `lib/aw.py` | Abrufe bei abgeordnetenwatch: `json_abrufen(url, user_agent)` mit bis zu 5 Versuchen bei 429 und 5xx (Retry-After der Quelle, sonst 3, 6, 12, 24 s); `wartezeit()` und `wiederholen_bei()` nutzt auch `fetch_abgeordnete.py` |
| `lib/quelle.py` | Gemeinsamer Ablauf für jeden Abruf einer fremden Quelle: `with Lauf(slug, conn, schreiben=...)` protokolliert in `data_update_log`, setzt `last_fetched`, `last_success`, `last_error` in `data_sources`, `abrufen()` wiederholt bei 429 und 5xx und legt die Rohantwort 14 Tage unter `data/raw/<slug>/` ab, `pruefen()` bricht ab, bevor geschrieben wird. Ohne `schreiben` Trockenlauf. Neue Quellen nutzen das statt eigener Protokoll-Logik |
| `lib/groq.py` | `chat_completion(messages, model, max_tokens, temperature)` mit voller Retry-Logik (5 Versuche, 429-Backoff, Anti-Abuse-Erkennung) |

| Datei | Zweck |
|-------|--------|
| `backfill_diffs.py` | Letzte 30 Tage Git-Commits im Gesetze-Repo, Diffs nach DB backfillen |
| `backfill_eu_betreff.py` | Betreffzeilen zu EU-Akten aus EUR-Lex-HTML nachziehen |
| `backfill_tenors.py` | Tenor-Felder für Urteile nachziehen (BeautifulSoup) |
| `backfill_urteile_metadaten.py` | Urteile ohne Datum, Senat, Typ, Aktenzeichen aus dem XML-ZIP je Entscheidung nachtragen (ohne `--schreiben` nur Probelauf) |
| `bundestag_gesetze_diffs.py` | Tages-Diffs aus Git-Repo als JSON |
| `gii_parse.py` | TOC und Norm-XML parsen (lxml) |
| `gii_match.py` | `doknr` / Slug zu `gesetze.id` |
| `gii_sync.py` | Taeglicher inkrementeller Sync inkl. `gesetze_sync_log` |
| `gii_initial_import.py` | Erstimport oder Stichprobe (`--limit N`) |
| `gesetze_mapping_overrides.json` | BJNR zu bestehendem `kuerzel` |
| `enrich_eu_urteile.py` | EU-Urteile anreichern (EUR-Lex, RDF, SPARQL) |
| `fetch_abgeordnete.py` | Abgeordnete AW-API → `abgeordnete`, inkl. Mandatsdauer und aktueller Fraktion. Wer nicht mehr in der Liste der Wahlperiode steht, bekommt `mandat_bis` aus dem Einzelabruf (nur bei vollständiger Liste, höchstens 30). Wiederholt bei 429; scheitert ein Einzelabruf trotzdem, bleibt das Mandat bis zum nächsten Lauf offen |
| `fetch_abgeordnete_fotos.py` | Fehlende `foto_url`/`politiker_id` in `abgeordnete` per AW-API nachziehen |
| `fetch_abstimmungen.py` | Namentliche Abstimmungen → `abstimmungen` und `abstimmung_details` (Einleitungstext ohne HTML; Links mit Drucksachennummer, ohne Seiten von abgeordnetenwatch; Ergebnis aus Ja gegen Nein, bei Beschlussempfehlungen gelten die Stimmen der Empfehlung) |
| `fetch_votes.py` | Einzelstimmen aus Poll-Details (`related_data=votes`) → `votes`. Wartet, solange `fetch_abstimmungen.py` läuft (PID-Lock `logs/fetch_abstimmungen.pid`, höchstens 30 Minuten), wiederholt bei 429 |
| `kurztexte_abstimmungen.py` | Kurztext je Abstimmung → `abstimmung_details.kurztext`/`kurztext_en` (Claude-CLI, Max-Plan). Schreibt neu, wenn sich die Beschreibung ändert; fällt ein Text zweimal durch die Prüfung, bleibt er leer (`--fehlgeschlagene` versucht es nochmal, `--poll ID` schreibt eine neu, `--probelauf` schreibt nichts) |
| `fetch_bgbl.py` | BGBl-Ticker → Zuordnung zu `aenderungen` |
| `fetch_eu_recht.py` | EU-Rechtsakte SPARQL → `eu_rechtsakte`; Dokumentdatum in der Zukunft wird durch das Datum aus dem Titel ersetzt |
| `fetch_lobbyregister.py` | Lobbyregister API (`sucheDetailJson`) → `lobbyregister` + `lobby_regulatory_projects` (Upsert) |
| `fetch_versammlungen_berlin.py` | Demonstrations-Tracker: Liste der Polizei Berlin archivieren (gzip, nur bei Änderung) und nach `versammlungen` upserten, Status `vergangen`/`vor_termin_entfernt` nachführen; `--rebuild` baut alles aus dem Archiv neu |
| `classify_versammlungen.py` | Themenkategorie für Versammlungen per Claude CLI (Batches à 120, max. 5 Aufrufe/Lauf) |
| `fetch_eu_urteile.py` | EU-Gerichte EuGH/EuG per SPARQL + Fallback |
| `fetch_urteile.py` | RSS rechtsprechung-im-internet → `urteile`; trägt bei Zeilen ohne Datum Senat, Typ, Datum, Aktenzeichen nach, solange sie im Feed stehen |
| `fix_geojson_winding.py` | GeoJSON-Winding für Karten (RFC 7946) |
| `import_diffs_to_db.py` | `data/diffs/YYYY-MM-DD.json` → MariaDB |
| `import_wahlen.py` | GERDA/Wahldaten-CSV (`/mnt/data/wahlen`) → `wahlen`. Ohne Argumente wie bisher Kreisebene (alle Länder). `--ebene gemeinde --land 10` schreibt zusätzlich Gemeindezeilen (8-stellige AGS, `ebene='gemeinde'`) für den Gemeindeatlas: Landtags-, Kommunal-, Europa- und Bundestagswahlen, harmonisierte Dateien zuerst. `--trockenlauf` zählt nur, `--dir` anderer Datenordner. Einmalig je Land, erneut nach neuen GERDA-Releases |
| `fetch_ep.py` | EU-Parlament von HowTheyVote.eu. Ohne `--schreiben` Trockenlauf (abrufen, prüfen, zählen), `--alles` auch bei unverändertem Export, `--ordner PFAD` liest einen entpackten Export. Leser in `scripts/lib/ep.py` |
| `uebersetze_ep_titel.py` | Deutsche Titel der EU-Abstimmungen, `--probelauf` speichert nichts |
| `import_regionen.py` | Verwaltungsgebiete **VG250-EW** (BKG, dl-de/by-2-0; nur dieses Paket hat EWZ und KFL) → `regionen`, Einwohner, Fläche und Dichte → `regionaldaten`, Gemeinde-GeoJSON je Land nach `data/karten/gemeinden-<land>.geojson` (`--karte 10`); daraus baut der Dashboard-Deploy die Gemeindekarte. Eingabe drei GeoJSON in WGS84 aus dem GeoPackage (ogr2ogr, Anleitung im Dateikopf). `--gebietsstand` und `--stand` aus `aktualitaet.txt` des Pakets mitgeben. Ohne `--schreiben` Trockenlauf. Jährlich von Hand, sobald das BKG den neuen Stand 31.12. veröffentlicht (meist im Sommer). Erster Lauf 02.12.2026: 11.365 Gebiete, Stand 31.12.2025. Leser in `scripts/lib/regionen.py` |
| `import_regionalstatistik.py` | Regionaldatenbank (regionalstatistik.de, GENESIS-Webservice, dl-de/by-2-0) → `regionaldaten`. Tabellen und Kennzahlen in `scripts/config/regionalstatistik.json` (Codes erst mit `--katalog '13111*'` pruefen, dann `geprueft` setzen). Kennung in `.env`: `GENESIS_REGIO_USER`, `GENESIS_REGIO_PASS`. Abruf per POST (GENESIS gibt auf GET 405), Antwort als ZIP. Ohne `--schreiben` Trockenlauf mit Abgleich gegen `regionen`, `--land 10` je Land (ganz Deutschland legt GENESIS als Job ab), `--tabelle CODE`, `--datei CODE=PFAD` fuer Handdownloads. Eine Tabelle mit mehreren Wertvariablen steht je Kennzahl einmal in der Konfiguration (`wert_spalte`) und wird je Lauf einmal geladen; `abgeleitet` rechnet Quoten aus Werten desselben Laufs (Pendlerquoten, Migration 028). Monatlich am 3. um 05:40 UTC (`config/regional.cron.fragment`). Leser in `scripts/lib/regionalstatistik.py` |
| `import_gemeindefinanzen.py` | Regionaldatenbank, Tabelle 71327-Z-05 (Schulden der Kern- und Extrahaushalte, Gemeinden, dl-de/by-2-0) → `regionaldaten` (`schulden_je_ew` = Kernhaushalt beim nicht-öffentlichen Bereich, `kassenkredite_je_ew` = Kassenkredite beider Bereiche, je Einwohner am 30.06.). Eigene Regionalschlüssel: Abruf mit `regionalvariable=FAMTGEM`, `regionalkey=F10*`; gelesen wird nur FGEMEIN (`F1004105180` → AGS `10041518`, Codes auf 1 sind Kreisverwaltungen). Kreis und Land als Summe der Gemeinden. Kennung wie Regionaldatenbank. Ohne `--schreiben` Trockenlauf, `--datei` für eine Datei von Hand. Monatlich am 3. um 05:45 UTC. Leser in `scripts/lib/gemeindefinanzen.py` |
| `import_mastr.py` | Marktstammdatenregister der Bundesnetzagentur (Gesamtdatenexport, dl-de/by-2-0) → `regionaldaten`. Adresse aus der Seite Datendownload, ZIP nach `data/raw/mastr/` (nur das jüngste bleibt, ca. 3 GB, entpackt über 60 GB: nie entpacken). Liest `EinheitenSolar_*`, `EinheitenWind`, `EinheitenStromSpeicher_*` gestreamt (UTF-16, iterparse), nur Gemeindeschlüssel des Landes. Leistung am 31.12. je Jahr ab 2000, Kreis und Land als Summe. Ohne `--schreiben` Trockenlauf, `--datei` für ein vorhandenes ZIP. Monatlich am 4. um 03:30 UTC. Leser in `scripts/lib/mastr.py` |
| `import_ba_arbeitsmarkt.py` | BA-Statistik "Arbeitslose bzw. Arbeitslosenquoten, Zeitreihe, Länder, Kreise und Gemeinden" (ZIP mit zwei XLSX, ohne Schlüssel, frei mit Quellenangabe "Statistik der Bundesagentur für Arbeit") → `regionaldaten` (`arbeitslose`, `arbeitslosenquote` bezogen auf alle zivilen Erwerbspersonen, Monatsende). Liest Land und Kreise aus Blatt `Gesamt`. Ohne `--schreiben` Trockenlauf mit Abgleich gegen `regionen`, `--archiv JJJJ` Jahresarchiv für ältere Monate, `--datei` für ein ZIP von Hand. Wöchentlich Mo 05:50 UTC. Leser in `scripts/lib/ba_arbeitsmarkt.py` |
| `fetch_strom.py` | Strompreise von energy-charts.info. Ohne `--schreiben` Trockenlauf, `--tage N` rückwirkend, `--von/--bis` Altbestand in Monatsstücken, `--morgen-noetig` für die Läufe am Mittag. 3 s Pause zwischen Zonen, wiederholt bei 429. Leser und Rechenregeln in `scripts/lib/strom.py` |
| `import_wahl_amtlich.py` | Amtliche Kreisergebnisse von Bundestags- und Europawahl (Dateien der Bundeswahlleiterin) und von Landtagswahlen (`state JJJJ --land NN`, je Wahl ein Leser in `LAENDER`) → `wahlen`. Ohne `--schreiben` nur Prüfung und Vergleich; schreibt nur bei bestandenen Prüfungen (Zahl der Kreise, Summen gegen die amtliche Gesamtzeile). `--auto` für Cron (Fragment: `config/wahl-amtlich.cron.fragment`, eingebaut seit 24.11.2026). Leser in `scripts/lib/wahl_amtlich.py` |
| `import_world_indicators.py` | World-Bank-artige Indikatoren → `world_indicators` |
| `import_baci.py` | CEPII BACI HS17 (2017-2024) → `trade_flows_v2` inkl. `TOTAL`, Sections I-XXI und `OTHER` mit Audit-Context in `data_update_log` |
| `match_abstimmungen.py` | DIP-Abgleich `aenderungen` ↔ `abstimmungen` |
| `fetch_kleine_anfragen.py` | DIP → `kleine_anfragen` (Antworten auf Kleine Anfragen, Volltext, Fraktion, Sachgebiete); `--seit JJJJ-MM-TT` für Backfill |
| `summarize_kleine_anfragen.py` | Claude-CLI: Zusammenfassung, Schlagzeile, Kernzahlen (jede gegen den Volltext geprüft), story_wert |
| `wochenliste_kleine_anfragen.py` | Themenliste der Woche als Markdown (nur lesend) |
| `nachziehen_teuro_kleine_anfragen.py` | Einmalig: "T Euro" (Tausend Euro) in gespeicherten Zusammenfassungen und Kernzahlen in lesbare Beträge umrechnen; `--probelauf` zeigt vorher/nachher |
| `migrate_eu_urteile.py` | Schema-Hilfe `eu_urteile` / `eu_urteil_rechtsakte` |
| `resummarize_claude.py` | EU-Urteile neu zusammenfassen (Claude CLI) |
| `resummarize_rechtsakte.py` | EU-Rechtsakte neu zusammenfassen (Claude) |
| `summarize_eu_recht.py` | KI-Zusammenfassungen `eu_rechtsakte` (Groq) |
| `summarize_eu_urteile.py` | KI-Zusammenfassungen `eu_urteile` DE/EN (Groq) |
| `summarize_gesetze_resilient.py` | Kurz-Zusammenfassungen `aenderungen` (Groq, Retry + Backoff, `--limit N`) — Produktions-Cron 07:00 |
| `summarize_gesetze_claude.py` | DE+EN-Zusammenfassungen `aenderungen` (Claude CLI, Max Plan) — manuelles Qualitäts-Tool |
| `summarize_urteile.py` | Kurz-Zusammenfassungen Bundesgerichte (Groq) |
| `backup_gesetze_db.sh` | Tägliches DB-Backup `respublica_gesetze` (Cron 03:30, Retention 7/28 Tage) |
| `api_snapshot.sh` | Response-Snapshot aller API-Routen für Refactoring-Verifikation (`diff -r` vor/nach) |

## 7. Logs

Cron-/Import-Ausgaben: `logs/cron.log`; GII-Sync: `logs/gii_sync_YYYY-MM-DD.log`; Lobbyregister-Sync: `logs/fetch_lobbyregister.log`; Stimmen-Sync: `logs/fetch_votes.log`; Foto-Sync Abgeordnete: `logs/fetch_abgeordnete_fotos.log`; weitere Logdateien z. B. in `logs/` pro Skript. TOC-Cache: `data/gii_toc.xml`.

---

**Zuletzt aktualisiert:** 12. Juni 2026 (Refactoring Phase 2 C2: `api/index.js` in Domain-Router unter `api/routes/` zerlegt, `api/lib/db.js` + `api/lib/helpers.js`; Phase 2 C1: Error-Middleware; Phase 1 B3–B5)
