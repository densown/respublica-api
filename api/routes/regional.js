"use strict";

/**
 * Regionaldaten: Gebiete, Kennzahlen und Werte fuer den Gemeindeatlas.
 *
 *   /api/regionen?land=10&ebene=gemeinde      Gebiete eines Landes
 *   /api/regionen/suche?q=voelk&land=10        Suche nach Name oder PLZ
 *   /api/regionen/:ags                         Steckbrief: Stammdaten, jede aktive
 *                                              Kennzahl mit letztem Wert, Vorwert,
 *                                              Landesmittel und Rang, Quelle und Stand
 *   /api/regional/kennzahlen?land=10           Katalog, nur Kennzahlen mit Werten
 *   /api/regional/karte?kennzahl=..&land=10    Wert je Gebiet zu einem Zeitpunkt, mit
 *                                              Skala und den Zeitpunkten, die es gibt
 *   /api/regional/reihe?ags=a,b&kennzahl=..    Zeitreihen fuer Steckbrief und Vergleich; Kreis/Land ohne eigene
 *                                              Werte als Summe der Gemeinden (nur Anzahlen, summe: true)
 *
 * Grundlage sind regionen, kennzahlen und regionaldaten (Migration 025). Jede
 * Antwort traegt `quelle` (aus data_sources ueber kennzahlen.quelle_slug) und
 * `stand` (juengster erfolgreicher Abruf), damit die App keine Angabe von Hand
 * pflegt. Wahlen liegen weiter in wahlen (api/routes/wahlen.js, Parameter ebene).
 *
 * AGS: 2 Stellen Land, 5 Kreis, 8 Gemeinde. Der Steckbrief vergleicht mit dem
 * Mittel der Gebiete derselben Ebene im selben Land.
 */

const express = require("express");
const router = express.Router();
const { getPool } = require("../lib/db");
const { asyncHandler } = require("../lib/errors");
const { parsePagination } = require("../lib/validate");

const AGS_RE = /^\d{2}(\d{3}(\d{3})?)?$/;
const LAND_RE = /^(0[1-9]|1[0-6])$/;
const SLUG_RE = /^[a-z0-9_]{1,60}$/;
const DATUM_RE = /^\d{4}-\d{2}-\d{2}$/;
const EBENEN = new Set(["land", "kreis", "gemeinde"]);

function lang(req) {
  return String(req.query.lang || "").trim().toLowerCase() === "en" ? "en" : "de";
}

function ebeneVonAgs(ags) {
  return ags.length === 2 ? "land" : ags.length === 5 ? "kreis" : "gemeinde";
}

function iso(v) {
  if (v == null) return null;
  const d = v instanceof Date ? v : new Date(v);
  return Number.isNaN(d.getTime()) ? null : d.toISOString();
}

/** DATE kommt als Date in Serverzeit: nicht ueber UTC schieben. */
function tag(d) {
  if (d == null) return null;
  if (d instanceof Date) {
    const p = (n) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}`;
  }
  return String(d).slice(0, 10);
}

const zahl = (v) => (v == null ? null : Number(v));

function mapRegion(r) {
  return {
    ags: r.ags,
    ebene: r.ebene,
    name: r.name,
    typ: r.typ ?? null,
    land: r.land,
    kreis: r.kreis ?? null,
    flaeche_km2: zahl(r.flaeche_km2),
    einwohner: r.einwohner == null ? null : Number(r.einwohner),
    einwohner_stand: tag(r.einwohner_stand),
    lat: zahl(r.lat),
    lon: zahl(r.lon),
    gueltig_bis: tag(r.gueltig_bis),
  };
}

function mapKennzahl(k, l) {
  return {
    slug: k.slug,
    name: l === "en" ? k.name_en : k.name_de,
    einheit: k.einheit,
    dezimalen: Number(k.dezimalen),
    takt: k.takt,
    ebene_min: k.ebene_min,
    bereich: k.bereich,
    beschreibung: (l === "en" ? k.beschreibung_en : k.beschreibung_de) ?? null,
    sortierung: Number(k.sortierung),
  };
}

/** Quelle und Stand aus data_sources, nach Slug. */
async function quellen(pool, slugs, l) {
  const liste = [...new Set(slugs.filter(Boolean))];
  if (!liste.length) return new Map();
  const [rows] = await pool.query(
    `SELECT slug, name, name_de, provider, url, license, license_url, last_success
     FROM data_sources WHERE slug IN (?)`,
    [liste],
  );
  const m = new Map();
  for (const r of rows) {
    m.set(r.slug, {
      slug: r.slug,
      name: (l === "de" && r.name_de) || r.name,
      herausgeber: r.provider,
      url: r.url ?? null,
      lizenz: r.license ?? null,
      lizenz_url: r.license_url ?? null,
      stand: iso(r.last_success),
    });
  }
  return m;
}

// --- Gebiete -----------------------------------------------------------

router.get("/regionen", asyncHandler(async (req, res) => {
  const land = String(req.query.land || "").trim();
  const ebene = String(req.query.ebene || "gemeinde").trim();
  if (!LAND_RE.test(land) || !EBENEN.has(ebene)) {
    res.status(400).json({ error: "land (zweistellig) und ebene (land, kreis, gemeinde) erforderlich" });
    return;
  }
  const [rows] = await getPool().query(
    `SELECT ags, ebene, name, typ, land, kreis, flaeche_km2, einwohner, einwohner_stand, lat, lon, gueltig_bis
     FROM regionen WHERE land = ? AND ebene = ? AND gueltig_bis IS NULL ORDER BY name`,
    [land, ebene],
  );
  res.json({ land, ebene, regionen: rows.map(mapRegion) });
}));

router.get("/regionen/suche", asyncHandler(async (req, res) => {
  const q = String(req.query.q || "").trim();
  const land = String(req.query.land || "").trim();
  const { limit } = parsePagination(req.query, { defLimit: 10, maxLimit: 50 });
  if (q.length < 2 || q.length > 80 || (land && !LAND_RE.test(land))) {
    res.status(400).json({ error: "q (2 bis 80 Zeichen) erforderlich, land zweistellig" });
    return;
  }
  const pool = getPool();
  const params = [];
  let wo = "r.gueltig_bis IS NULL AND r.ebene IN ('kreis', 'gemeinde')";
  if (land) {
    wo += " AND r.land = ?";
    params.push(land);
  }
  let rows;
  if (/^\d{3,5}$/.test(q)) {
    // PLZ (auch Anfang einer PLZ)
    [rows] = await pool.query(
      `SELECT DISTINCT r.ags, r.ebene, r.name, r.typ, r.land, r.kreis, r.einwohner, p.plz
       FROM plz_gemeinden p INNER JOIN regionen r ON r.ags = p.ags
       WHERE p.plz LIKE ? AND ${wo} ORDER BY p.plz, r.name LIMIT ?`,
      [`${q}%`, ...params, limit],
    );
  } else {
    // Name: Treffer am Wortanfang zuerst, dann im Wort
    [rows] = await pool.query(
      `SELECT r.ags, r.ebene, r.name, r.typ, r.land, r.kreis, r.einwohner, NULL AS plz
       FROM regionen r
       WHERE (r.name LIKE ? OR r.name LIKE ?) AND ${wo}
       ORDER BY (r.name LIKE ?) DESC, r.ebene = 'gemeinde' DESC, r.einwohner DESC, r.name LIMIT ?`,
      [`${q}%`, `% ${q}%`, ...params, `${q}%`, limit],
    );
  }
  res.json({
    q,
    treffer: rows.map((r) => ({
      ags: r.ags,
      ebene: r.ebene,
      name: r.name,
      typ: r.typ ?? null,
      land: r.land,
      kreis: r.kreis ?? null,
      einwohner: r.einwohner == null ? null : Number(r.einwohner),
      plz: r.plz ?? null,
    })),
  });
}));

router.get("/regionen/:ags", asyncHandler(async (req, res) => {
  const ags = String(req.params.ags || "").trim();
  const l = lang(req);
  if (!AGS_RE.test(ags)) {
    res.status(400).json({ error: "ags: 2, 5 oder 8 Stellen" });
    return;
  }
  const pool = getPool();
  const [[r]] = await pool.query(
    `SELECT ags, ebene, name, typ, land, kreis, flaeche_km2, einwohner, einwohner_stand, lat, lon, gueltig_bis
     FROM regionen WHERE ags = ? LIMIT 1`,
    [ags],
  );
  if (!r) {
    res.status(404).json({ error: "Nicht gefunden" });
    return;
  }
  const region = mapRegion(r);
  const ebene = ebeneVonAgs(ags);

  // Uebergeordnete Gebiete und Nachbarn im selben Kreis (fuer Links)
  const oben = [];
  if (ebene !== "land") oben.push(ags.slice(0, 2));
  if (ebene === "gemeinde") oben.push(ags.slice(0, 5));
  const [uebergeordnet] = oben.length
    ? await pool.query("SELECT ags, ebene, name, typ, land, kreis FROM regionen WHERE ags IN (?) ORDER BY ebene", [oben])
    : [[]];
  const [[plzRows], [geschwister]] = await Promise.all([
    pool.query("SELECT plz FROM plz_gemeinden WHERE ags = ? ORDER BY plz", [ags]),
    ebene === "gemeinde"
      ? pool.query(
          "SELECT ags, name, typ, einwohner FROM regionen WHERE kreis = ? AND ebene = 'gemeinde' AND ags <> ? AND gueltig_bis IS NULL ORDER BY name",
          [r.kreis, ags],
        )
      : Promise.resolve([[]]),
  ]);

  // Kennzahlen: letzter Wert, Vorwert, Mittel und Rang unter den Gebieten derselben Ebene im Land
  const [kz] = await pool.query(
    `SELECT k.*, d.zeitpunkt, d.wert, d.wert_status
     FROM kennzahlen k
     INNER JOIN regionaldaten d ON d.kennzahl = k.slug AND d.ags = ?
       AND d.zeitpunkt = (SELECT MAX(zeitpunkt) FROM regionaldaten WHERE kennzahl = k.slug AND ags = ? AND wert IS NOT NULL)
     WHERE k.aktiv = 1
     ORDER BY k.bereich, k.sortierung`,
    [ags, ags],
  );
  const kennzahlen = [];
  for (const k of kz) {
    const [[vor]] = await pool.query(
      `SELECT zeitpunkt, wert FROM regionaldaten
       WHERE kennzahl = ? AND ags = ? AND zeitpunkt < ? AND wert IS NOT NULL ORDER BY zeitpunkt DESC LIMIT 1`,
      [k.slug, ags, k.zeitpunkt],
    );
    let vergleich = null;
    if (ebene !== "land") {
      const [[v]] = await pool.query(
        `SELECT AVG(d.wert) AS mittel, COUNT(*) AS n,
                SUM(d.wert > (SELECT wert FROM regionaldaten WHERE kennzahl = ? AND ags = ? AND zeitpunkt = ?)) AS hoeher
         FROM regionaldaten d INNER JOIN regionen r ON r.ags = d.ags
         WHERE d.kennzahl = ? AND d.zeitpunkt = ? AND d.wert IS NOT NULL
           AND r.land = ? AND r.ebene = ? AND r.gueltig_bis IS NULL`,
        [k.slug, ags, k.zeitpunkt, k.slug, k.zeitpunkt, r.land, ebene],
      );
      if (v && Number(v.n) > 0) {
        vergleich = { mittel: zahl(v.mittel), rang: Number(v.hoeher) + 1, von: Number(v.n), ebene, land: r.land };
      }
    }
    kennzahlen.push({
      ...mapKennzahl(k, l),
      quelle_slug: k.quelle_slug,
      wert: zahl(k.wert),
      wert_status: k.wert_status ?? null,
      zeitpunkt: tag(k.zeitpunkt),
      vorwert: vor ? { wert: zahl(vor.wert), zeitpunkt: tag(vor.zeitpunkt) } : null,
      vergleich,
    });
  }
  const q = await quellen(pool, kennzahlen.map((k) => k.quelle_slug).concat(["bkg-vg250"]), l);
  res.json({
    region,
    uebergeordnet: uebergeordnet.map((u) => ({ ags: u.ags, ebene: u.ebene, name: u.name, typ: u.typ ?? null })),
    nachbarn_im_kreis: geschwister.map((g) => ({ ags: g.ags, name: g.name, typ: g.typ ?? null, einwohner: g.einwohner == null ? null : Number(g.einwohner) })),
    plz: plzRows.map((p) => p.plz),
    kennzahlen: kennzahlen.map((k) => ({ ...k, quelle: q.get(k.quelle_slug) ?? null })),
    quelle_stammdaten: q.get("bkg-vg250") ?? null,
  });
}));

// --- Kennzahlen und Werte ---------------------------------------------

router.get("/regional/kennzahlen", asyncHandler(async (req, res) => {
  const land = String(req.query.land || "").trim();
  const l = lang(req);
  if (land && !LAND_RE.test(land)) {
    res.status(400).json({ error: "land zweistellig" });
    return;
  }
  const pool = getPool();
  // Nur Kennzahlen, fuer die im Land Werte vorliegen, mit Spanne der Zeitpunkte
  const params = [];
  let join = "INNER JOIN regionaldaten d ON d.kennzahl = k.slug AND d.wert IS NOT NULL";
  if (land) {
    join += " INNER JOIN regionen r ON r.ags = d.ags AND r.land = ?";
    params.push(land);
  }
  const [rows] = await pool.query(
    `SELECT k.*, MIN(d.zeitpunkt) AS von, MAX(d.zeitpunkt) AS bis, COUNT(DISTINCT d.zeitpunkt) AS zeitpunkte
     FROM kennzahlen k ${join}
     WHERE k.aktiv = 1
     GROUP BY k.slug ORDER BY k.bereich, k.sortierung`,
    params,
  );
  const q = await quellen(pool, rows.map((k) => k.quelle_slug), l);
  res.json({
    land: land || null,
    kennzahlen: rows.map((k) => ({
      ...mapKennzahl(k, l),
      von: tag(k.von),
      bis: tag(k.bis),
      zeitpunkte: Number(k.zeitpunkte),
      quelle: q.get(k.quelle_slug) ?? null,
    })),
  });
}));

router.get("/regional/karte", asyncHandler(async (req, res) => {
  const kennzahl = String(req.query.kennzahl || "").trim();
  const land = String(req.query.land || "").trim();
  const ebene = String(req.query.ebene || "gemeinde").trim();
  const zeitpunkt = String(req.query.zeitpunkt || "").trim();
  const l = lang(req);
  if (!SLUG_RE.test(kennzahl) || !LAND_RE.test(land) || !EBENEN.has(ebene) || ebene === "land" || (zeitpunkt && !DATUM_RE.test(zeitpunkt))) {
    res.status(400).json({ error: "kennzahl, land (zweistellig) und ebene (kreis oder gemeinde) erforderlich, zeitpunkt JJJJ-MM-TT" });
    return;
  }
  const pool = getPool();
  const [[k]] = await pool.query("SELECT * FROM kennzahlen WHERE slug = ? AND aktiv = 1 LIMIT 1", [kennzahl]);
  if (!k) {
    res.status(404).json({ error: "Kennzahl unbekannt" });
    return;
  }
  const [zeiten] = await pool.query(
    `SELECT DISTINCT d.zeitpunkt FROM regionaldaten d INNER JOIN regionen r ON r.ags = d.ags
     WHERE d.kennzahl = ? AND r.land = ? AND r.ebene = ? AND d.wert IS NOT NULL ORDER BY d.zeitpunkt`,
    [kennzahl, land, ebene],
  );
  const zeitpunkte = zeiten.map((z) => tag(z.zeitpunkt));
  if (!zeitpunkte.length) {
    res.status(404).json({ error: "keine Werte für diese Kennzahl auf dieser Ebene" });
    return;
  }
  const gewaehlt = zeitpunkt && zeitpunkte.includes(zeitpunkt) ? zeitpunkt : zeitpunkte[zeitpunkte.length - 1];
  const [rows] = await pool.query(
    `SELECT r.ags, r.name, d.wert, d.wert_status FROM regionen r
     LEFT JOIN regionaldaten d ON d.ags = r.ags AND d.kennzahl = ? AND d.zeitpunkt = ?
     WHERE r.land = ? AND r.ebene = ? AND r.gueltig_bis IS NULL ORDER BY r.ags`,
    [kennzahl, gewaehlt, land, ebene],
  );
  const werte = rows.map((r) => zahl(r.wert)).filter((v) => v != null).sort((a, b) => a - b);
  const quantil = (p) => (werte.length ? werte[Math.min(werte.length - 1, Math.floor(p * (werte.length - 1)))] : null);
  const q = await quellen(pool, [k.quelle_slug], l);
  res.json({
    kennzahl: mapKennzahl(k, l),
    land,
    ebene,
    zeitpunkt: gewaehlt,
    zeitpunkte,
    skala: werte.length
      ? { min: werte[0], max: werte[werte.length - 1], q20: quantil(0.2), q40: quantil(0.4), q60: quantil(0.6), q80: quantil(0.8), mittel: werte.reduce((a, b) => a + b, 0) / werte.length }
      : null,
    gebiete: rows.map((r) => ({ ags: r.ags, name: r.name, wert: zahl(r.wert), wert_status: r.wert_status ?? null })),
    quelle: q.get(k.quelle_slug) ?? null,
  });
}));

router.get("/regional/reihe", asyncHandler(async (req, res) => {
  const kennzahl = String(req.query.kennzahl || "").trim();
  const agsListe = String(req.query.ags || "").split(",").map((s) => s.trim()).filter(Boolean);
  const l = lang(req);
  if (!SLUG_RE.test(kennzahl) || !agsListe.length || agsListe.length > 4 || !agsListe.every((a) => AGS_RE.test(a))) {
    res.status(400).json({ error: "kennzahl und ags (1 bis 4, kommagetrennt) erforderlich" });
    return;
  }
  const pool = getPool();
  const [[k]] = await pool.query("SELECT * FROM kennzahlen WHERE slug = ? AND aktiv = 1 LIMIT 1", [kennzahl]);
  if (!k) {
    res.status(404).json({ error: "Kennzahl unbekannt" });
    return;
  }
  const [rows] = await pool.query(
    `SELECT d.ags, r.name, d.zeitpunkt, d.wert, d.wert_status FROM regionaldaten d
     INNER JOIN regionen r ON r.ags = d.ags
     WHERE d.kennzahl = ? AND d.ags IN (?) ORDER BY d.ags, d.zeitpunkt`,
    [kennzahl, agsListe],
  );
  const je = new Map(agsListe.map((a) => [a, { ags: a, name: null, werte: [] }]));
  for (const r of rows) {
    const e = je.get(r.ags);
    if (!e) continue;
    e.name = r.name;
    e.werte.push({ zeitpunkt: tag(r.zeitpunkt), wert: zahl(r.wert), wert_status: r.wert_status ?? null });
  }
  // Kreis oder Land ohne eigene Werte: Summe der Gemeinden, aber nur fuer
  // Anzahlen (Einheit "Personen") und nur fuer Zeitpunkte, zu denen jede
  // heutige Gemeinde einen Wert hat. Eine Quote laesst sich nicht addieren.
  if (k.einheit === "Personen") {
    for (const e of je.values()) {
      if (e.werte.length || !(e.ags.length === 2 || e.ags.length === 5)) continue;
      const spalte = e.ags.length === 2 ? "land" : "kreis";
      const [[{ n, name }]] = await pool.query(
        `SELECT COUNT(*) AS n, (SELECT name FROM regionen WHERE ags = ? LIMIT 1) AS name
         FROM regionen WHERE ebene = 'gemeinde' AND ${spalte} = ? AND gueltig_bis IS NULL`,
        [e.ags, e.ags],
      );
      if (!n) continue;
      const [summen] = await pool.query(
        `SELECT d.zeitpunkt, SUM(d.wert) AS wert FROM regionaldaten d
         INNER JOIN regionen r ON r.ags = d.ags AND r.ebene = 'gemeinde' AND r.${spalte} = ? AND r.gueltig_bis IS NULL
         WHERE d.kennzahl = ?
         GROUP BY d.zeitpunkt HAVING COUNT(d.wert) = ? ORDER BY d.zeitpunkt`,
        [e.ags, kennzahl, Number(n)],
      );
      e.name = name;
      e.summe = true;
      e.werte = summen.map((r) => ({ zeitpunkt: tag(r.zeitpunkt), wert: zahl(r.wert), wert_status: null }));
    }
  }
  const q = await quellen(pool, [k.quelle_slug], l);
  res.json({ kennzahl: mapKennzahl(k, l), reihen: [...je.values()], quelle: q.get(k.quelle_slug) ?? null });
}));

module.exports = router;
