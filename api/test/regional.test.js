"use strict";

// Regionaldaten mit Daten: Gebiete, Suche nach Name und PLZ, Steckbrief mit
// Vorwert, Landesmittel und Rang, Karte mit Skala und Zeitpunkten, Zeitreihe,
// Wahlen je Gemeinde getrennt von den Kreisen.
//
// Schreibt Testzeilen und laeuft deshalb nur in der Wegwerf-Datenbank der CI
// oder mit API_TEST_FIXTURES=1. Nie gegen die Live-Datenbank.

const test = require("node:test");
const assert = require("node:assert");
const request = require("supertest");

const app = require("../index.js");
const { getPool } = require("../lib/db");
const agent = request(app);

const MIT_DATEN = process.env.GITHUB_ACTIONS === "true" || process.env.API_TEST_FIXTURES === "1";
const skip = MIT_DATEN ? false : "schreibt Testzeilen, nur in der CI-Datenbank";

// Testland 99 gibt es nicht; LAND_RE laesst nur 01 bis 16 zu, deshalb Land 10 mit erfundenen AGS 109xx
const AGS = { land: "10", kreis: "10999", a: "10999001", b: "10999002", c: "10999003", kreis2: "10998", d: "10998001" };

async function aufraeumen(db) {
  await db.query("DELETE FROM regionaldaten WHERE ags LIKE '1099%' OR ags = '10'");
  await db.query("DELETE FROM plz_gemeinden WHERE ags LIKE '1099%'");
  await db.query("DELETE FROM regionen WHERE ags LIKE '1099%' OR ags = '10'");
  await db.query("DELETE FROM kennzahlen WHERE slug IN ('test_quote', 'test_leer', 'test_personen')");
  await db.query("DELETE FROM wahlen WHERE ags LIKE '1099%' AND election_year = 1902");
  await db.query("DELETE FROM data_sources WHERE slug = 'test-regional'");
}

test.before(async () => {
  if (!MIT_DATEN) return;
  const db = getPool();
  await aufraeumen(db);
  await db.query(
    `INSERT INTO data_sources (slug, name, name_de, provider, url, license, license_url, area, update_freq, last_success)
     VALUES ('test-regional', 'Test source', 'Testquelle', 'Testamt', 'https://example.org', 'dl-de/by-2-0', 'https://www.govdata.de/dl-de/by-2-0', 'regional', 'monthly', '2026-11-30 06:00:00')`,
  );
  await db.query(
    `INSERT INTO regionen (ags, ebene, name, typ, land, kreis, flaeche_km2, einwohner, einwohner_stand, lat, lon, abgerufen_am) VALUES
     ('10', 'land', 'Saarland', 'Land', '10', NULL, 2570, 990000, '2024-12-31', 49.4, 7.0, NOW()),
     ('10999', 'kreis', 'Testkreis', 'Landkreis', '10', '10999', 300, 30000, '2024-12-31', 49.3, 7.0, NOW()),
     ('10998', 'kreis', 'Zweitkreis', 'Landkreis', '10', '10998', 100, 10000, '2024-12-31', 49.2, 7.1, NOW()),
     ('10999001', 'gemeinde', 'Altdorf an der Saar', 'Gemeinde', '10', '10999', 100, 12000, '2024-12-31', 49.31, 7.01, NOW()),
     ('10999002', 'gemeinde', 'Neustadt', 'Stadt', '10', '10999', 120, 15000, '2024-12-31', 49.32, 7.02, NOW()),
     ('10999003', 'gemeinde', 'Dorf', 'Gemeinde', '10', '10999', 80, 3000, '2024-12-31', 49.33, 7.03, NOW()),
     ('10998001', 'gemeinde', 'Weiler', 'Gemeinde', '10', '10998', 100, 10000, '2024-12-31', 49.21, 7.11, NOW())`,
  );
  await db.query("INSERT INTO plz_gemeinden (plz, ags) VALUES ('66999', '10999001'), ('66999', '10999002'), ('66998', '10999003')");
  await db.query(
    `INSERT INTO kennzahlen (slug, name_de, name_en, einheit, dezimalen, takt, ebene_min, bereich, quelle_slug, sortierung) VALUES
     ('test_quote', 'Testquote', 'Test rate', '%', 1, 'jahr', 'gemeinde', 'test', 'test-regional', 1),
     ('test_leer', 'Ohne Werte', 'No values', '%', 1, 'jahr', 'gemeinde', 'test', 'test-regional', 2),
     ('test_personen', 'Testpersonen', 'Test persons', 'Personen', 0, 'jahr', 'gemeinde', 'test', 'test-regional', 3)`,
  );
  // Werte 2023 und 2024 fuer a, b, c, d; Dorf 2024 geheim; Kreis 2024
  await db.query(
    `INSERT INTO regionaldaten (ags, kennzahl, zeitpunkt, wert, wert_status, abgerufen_am) VALUES
     ('10999001', 'test_quote', '2023-12-31', 5.0, NULL, NOW()),
     ('10999001', 'test_quote', '2024-12-31', 6.0, NULL, NOW()),
     ('10999002', 'test_quote', '2023-12-31', 7.0, NULL, NOW()),
     ('10999002', 'test_quote', '2024-12-31', 9.0, NULL, NOW()),
     ('10999003', 'test_quote', '2023-12-31', 2.0, NULL, NOW()),
     ('10999003', 'test_quote', '2024-12-31', NULL, 'x', NOW()),
     ('10998001', 'test_quote', '2024-12-31', 3.0, NULL, NOW()),
     ('10999', 'test_quote', '2024-12-31', 6.5, NULL, NOW()),
     ('10999001', 'test_personen', '2023-06-30', 100, NULL, NOW()),
     ('10999002', 'test_personen', '2023-06-30', 200, NULL, NOW()),
     ('10999003', 'test_personen', '2023-06-30', 50, NULL, NOW()),
     ('10999001', 'test_personen', '2024-06-30', 110, NULL, NOW()),
     ('10999002', 'test_personen', '2024-06-30', 210, NULL, NOW())`,
  );
  // Wahlen 1902: Kreiszeile und zwei Gemeindezeilen
  await db.query(
    `INSERT INTO wahlen (typ, ags, ebene, ags_name, election_year, election_type, round, eligible_voters, number_voters, valid_votes, turnout, spd, cdu_csu, winning_party) VALUES
     ('state', '10999', 'kreis', 'Testkreis', 1902, '', 0, 1000, 600, 600, 0.6, 0.5, 0.3, 'spd'),
     ('state', '10999001', 'gemeinde', 'Altdorf an der Saar', 1902, '', 0, 400, 300, 300, 0.75, 0.7, 0.2, 'spd'),
     ('state', '10999002', 'gemeinde', 'Neustadt', 1902, '', 0, 600, 300, 300, 0.5, 0.3, 0.4, 'cdu_csu')`,
  );
});

test.after(async () => {
  if (MIT_DATEN) await aufraeumen(getPool());
  await getPool().end();
});

test("Gebiete eines Landes, nur gueltige, sortiert", { skip }, async () => {
  const r = await agent.get(`/api/regionen?land=${AGS.land}&ebene=gemeinde`);
  assert.strictEqual(r.status, 200);
  const namen = r.body.regionen.filter((x) => x.ags.startsWith("1099")).map((x) => x.name);
  assert.deepStrictEqual(namen, ["Altdorf an der Saar", "Dorf", "Neustadt", "Weiler"]);
  assert.strictEqual(r.body.regionen.find((x) => x.ags === AGS.a).einwohner, 12000);
  assert.strictEqual((await agent.get("/api/regionen?land=99")).status, 400);
});

test("Suche: Wortanfang vor Wortmitte, PLZ trifft mehrere Gemeinden", { skip }, async () => {
  const name = await agent.get(`/api/regionen/suche?q=saar&land=${AGS.land}`);
  assert.strictEqual(name.status, 200);
  const treffer = name.body.treffer.filter((x) => x.ags.startsWith("1099") || x.ags === "10");
  assert.ok(treffer.some((x) => x.ags === AGS.a)); // "an der Saar": Treffer im Wort
  const plz = await agent.get(`/api/regionen/suche?q=66999&land=${AGS.land}`);
  assert.deepStrictEqual(plz.body.treffer.map((x) => x.ags).sort(), [AGS.a, AGS.b]);
  assert.strictEqual(plz.body.treffer[0].plz, "66999");
  assert.strictEqual((await agent.get("/api/regionen/suche?q=a")).status, 400);
});

test("Steckbrief: Kennzahl mit Vorwert, Landesmittel, Rang, Quelle; Nachbarn und PLZ", { skip }, async () => {
  const r = await agent.get(`/api/regionen/${AGS.a}?lang=de`);
  assert.strictEqual(r.status, 200);
  assert.strictEqual(r.body.region.name, "Altdorf an der Saar");
  assert.deepStrictEqual(r.body.uebergeordnet.map((u) => u.ags), ["10", "10999"]);
  assert.deepStrictEqual(r.body.nachbarn_im_kreis.map((n) => n.ags), [AGS.c, AGS.b]);
  assert.deepStrictEqual(r.body.plz, ["66999"]);
  const k = r.body.kennzahlen.find((x) => x.slug === "test_quote");
  assert.ok(k, "Kennzahl mit Werten ist da");
  assert.ok(!r.body.kennzahlen.some((x) => x.slug === "test_leer"), "Kennzahl ohne Werte fehlt");
  assert.strictEqual(k.name, "Testquote");
  assert.strictEqual(k.wert, 6);
  assert.strictEqual(k.zeitpunkt, "2024-12-31");
  assert.deepStrictEqual(k.vorwert, { wert: 5, zeitpunkt: "2023-12-31" });
  // Gemeinden des Landes 2024 mit Wert: a 6, b 9, d 3 (c geheim). Mittel 6, Rang 2 von 3
  assert.strictEqual(k.vergleich.von, 3);
  assert.strictEqual(k.vergleich.rang, 2);
  assert.ok(Math.abs(k.vergleich.mittel - 6) < 1e-6);
  assert.strictEqual(k.quelle.lizenz, "dl-de/by-2-0");
  assert.strictEqual(k.quelle.stand, "2026-11-30T06:00:00.000Z");
  const en = await agent.get(`/api/regionen/${AGS.a}?lang=en`);
  assert.strictEqual(en.body.kennzahlen.find((x) => x.slug === "test_quote").name, "Test rate");
  assert.strictEqual((await agent.get("/api/regionen/10999999")).status, 404);
  assert.strictEqual((await agent.get("/api/regionen/abc")).status, 400);
});

test("Katalog nennt nur Kennzahlen mit Werten im Land, mit Spanne", { skip }, async () => {
  const r = await agent.get(`/api/regional/kennzahlen?land=${AGS.land}`);
  assert.strictEqual(r.status, 200);
  const k = r.body.kennzahlen.find((x) => x.slug === "test_quote");
  assert.ok(k && !r.body.kennzahlen.some((x) => x.slug === "test_leer"));
  assert.strictEqual(k.von, "2023-12-31");
  assert.strictEqual(k.bis, "2024-12-31");
  assert.strictEqual(k.zeitpunkte, 2);
});

test("Karte: juengster Zeitpunkt als Vorgabe, Skala, geheime Werte als Status, Kreise getrennt", { skip }, async () => {
  const r = await agent.get(`/api/regional/karte?kennzahl=test_quote&land=${AGS.land}&ebene=gemeinde`);
  assert.strictEqual(r.status, 200);
  assert.strictEqual(r.body.zeitpunkt, "2024-12-31");
  assert.deepStrictEqual(r.body.zeitpunkte, ["2023-12-31", "2024-12-31"]);
  const gebiete = r.body.gebiete.filter((g) => g.ags.startsWith("1099"));
  assert.strictEqual(gebiete.length, 4);
  assert.strictEqual(gebiete.find((g) => g.ags === AGS.c).wert, null);
  assert.strictEqual(gebiete.find((g) => g.ags === AGS.c).wert_status, "x");
  assert.strictEqual(r.body.skala.min, 3);
  assert.strictEqual(r.body.skala.max, 9);
  const alt = await agent.get(`/api/regional/karte?kennzahl=test_quote&land=${AGS.land}&ebene=gemeinde&zeitpunkt=2023-12-31`);
  assert.strictEqual(alt.body.gebiete.find((g) => g.ags === AGS.c).wert, 2);
  const kreise = await agent.get(`/api/regional/karte?kennzahl=test_quote&land=${AGS.land}&ebene=kreis`);
  assert.strictEqual(kreise.body.gebiete.find((g) => g.ags === AGS.kreis).wert, 6.5);
  assert.strictEqual((await agent.get(`/api/regional/karte?kennzahl=test_leer&land=${AGS.land}`)).status, 404);
  assert.strictEqual((await agent.get(`/api/regional/karte?kennzahl=gibt_es_nicht&land=${AGS.land}`)).status, 404);
  assert.strictEqual((await agent.get("/api/regional/karte?kennzahl=test_quote&land=10&ebene=land")).status, 400);
});

test("Zeitreihe fuer bis zu vier Gebiete", { skip }, async () => {
  const r = await agent.get(`/api/regional/reihe?kennzahl=test_quote&ags=${AGS.a},${AGS.c},${AGS.d}`);
  assert.strictEqual(r.status, 200);
  assert.strictEqual(r.body.reihen.length, 3);
  const a = r.body.reihen.find((x) => x.ags === AGS.a);
  assert.strictEqual(a.name, "Altdorf an der Saar");
  assert.deepStrictEqual(a.werte.map((w) => w.wert), [5, 6]);
  const c = r.body.reihen.find((x) => x.ags === AGS.c);
  assert.strictEqual(c.werte[1].wert_status, "x");
  assert.strictEqual((await agent.get("/api/regional/reihe?kennzahl=test_quote&ags=1,2,3,4,5")).status, 400);
  // Quote: Kreis ohne eigene Werte bleibt leer, keine Summe
  const q = await agent.get(`/api/regional/reihe?kennzahl=test_quote&ags=10998`);
  assert.deepStrictEqual(q.body.reihen[0].werte, []);
});

test("Zeitreihe: Kreis als Summe der Gemeinden, nur vollstaendige Zeitpunkte", { skip }, async () => {
  const r = await agent.get("/api/regional/reihe?kennzahl=test_personen&ags=10999001,10999,10");
  assert.strictEqual(r.status, 200);
  const kreis = r.body.reihen.find((x) => x.ags === "10999");
  assert.strictEqual(kreis.summe, true);
  assert.strictEqual(kreis.name, "Testkreis");
  // 2024 fehlt Dorf: kein Summenwert
  assert.deepStrictEqual(kreis.werte, [{ zeitpunkt: "2023-06-30", wert: 350, wert_status: null }]);
  // Land: Weiler (10998001) hat keine Werte, also kein Zeitpunkt vollstaendig
  assert.deepStrictEqual(r.body.reihen.find((x) => x.ags === "10").werte, []);
  assert.strictEqual(r.body.reihen.find((x) => x.ags === "10999001").summe, undefined);
});

test("Wahlen: Gemeindezeilen nur mit ebene=gemeinde, Kreisabfragen unveraendert", { skip }, async () => {
  const kreise = await agent.get("/api/wahlen/map?typ=state&year=1902");
  assert.strictEqual(kreise.status, 200);
  assert.deepStrictEqual(kreise.body.map((x) => x.ags).filter((a) => a.startsWith("1099")), [AGS.kreis]);
  const gem = await agent.get(`/api/wahlen/map?typ=state&year=1902&ebene=gemeinde&land=${AGS.land}`);
  assert.deepStrictEqual(gem.body.map((x) => x.ags).sort(), [AGS.a, AGS.b]);
  assert.strictEqual(gem.body.find((x) => x.ags === AGS.b).winning_party, "cdu_csu");
  assert.strictEqual((await agent.get("/api/wahlen/map?typ=state&year=1902&ebene=bezirk")).status, 400);
  // Region: acht Stellen liefern nur die Gemeinde, fuenf nur den Kreis
  const region = await agent.get(`/api/wahlen/region/${AGS.a}`);
  assert.strictEqual(region.status, 200);
  assert.strictEqual(region.body.elections.length, 1);
  assert.strictEqual(region.body.elections[0].spd, 0.7);
  const kreis = await agent.get(`/api/wahlen/region/${AGS.kreis}`);
  assert.strictEqual(kreis.body.elections.filter((e) => e.year === 1902).length, 1);
  // Jahre je Ebene; Gesamtergebnis zaehlt nur Kreise
  const jahre = await agent.get("/api/wahlen/years?typ=state&ebene=gemeinde");
  assert.ok(jahre.body.includes(1902));
  // mit land nur die Jahre dieses Landes
  const jahreLand = await agent.get("/api/wahlen/years?typ=state&ebene=gemeinde&land=10");
  assert.ok(jahreLand.body.includes(1902));
  const jahreFremd = await agent.get("/api/wahlen/years?typ=state&ebene=gemeinde&land=07");
  assert.deepStrictEqual(jahreFremd.body, []);
  const jahreFalsch = await agent.get("/api/wahlen/years?typ=state&land=xx");
  assert.strictEqual(jahreFalsch.status, 400);
  const gesamt = await agent.get("/api/wahlen/gesamt?typ=state&year=1902&state=10");
  assert.strictEqual(gesamt.body.kreise, 1);
});
