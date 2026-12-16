"use strict";

/**
 * Seiten der App fuer Abrufe ohne JavaScript.
 *
 * Die App (app.respublica.media) liefert fuer jede Adresse dieselbe leere
 * index.html, den Inhalt holt erst der Browser. Suchmaschinen, Reddit,
 * WhatsApp und KI-Suchen sehen deshalb fuer jede Abstimmung denselben Titel
 * und keinen Text. Diese Routen setzen Titel, Beschreibung, Vorschau-Angaben
 * und einen Kerntext direkt in die index.html der App:
 *
 *   GET /api/seiten/html?pfad=/bundestag/6773
 *   GET /api/seiten/html?pfad=/bundestag/abgeordnete/123
 *   GET /api/seiten/html?pfad=/gesetze/456
 *   GET /api/seiten/sitemap.xml
 *
 * Der Kerntext steht in <div id="root">. React ersetzt den Inhalt beim Start
 * (createRoot), Menschen sehen also weiter die App. nginx fragt diese Routen
 * nur fuer Einzelseiten ab und faellt bei jedem Fehler auf die statische
 * index.html zurueck, siehe deploy/nginx im Dashboard-Repo.
 */

const fs = require("fs");
const path = require("path");
const express = require("express");
const router = express.Router();

const { getPool } = require("../lib/db");
const { asyncHandler } = require("../lib/errors");
const { formatDate } = require("../lib/helpers");

const BASIS = "https://app.respublica.media";
const MARKE = "Res.Publica";
const BUNDESTAG_PERIOD = 161;
const SITEMAP_HOECHSTENS = 45000; // Grenze des Formats: 50.000 Adressen je Datei
const SITEMAP_HALTBARKEIT_MS = 60 * 60 * 1000;

/** index.html der gebauten App. Wechselt bei jedem Deploy, daher nach mtime gepuffert. */
function indexPfad() {
  return (
    process.env.DASHBOARD_INDEX ||
    path.join(__dirname, "..", "..", "..", "dashboard", "dist", "index.html")
  );
}

let indexPuffer = { mtimeMs: 0, pfad: "", html: null };

function indexHtml() {
  const pfad = indexPfad();
  try {
    const { mtimeMs } = fs.statSync(pfad);
    if (indexPuffer.html && indexPuffer.pfad === pfad && indexPuffer.mtimeMs === mtimeMs) {
      return indexPuffer.html;
    }
    indexPuffer = { mtimeMs, pfad, html: fs.readFileSync(pfad, "utf8") };
    return indexPuffer.html;
  } catch {
    return null;
  }
}

function esc(s) {
  return String(s ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

/** Auf ganze Woerter kuerzen, fuer Beschreibungen in Suchergebnissen. */
function kuerzen(text, max) {
  const t = String(text ?? "").replace(/\s+/g, " ").trim();
  if (t.length <= max) return t;
  const schnitt = t.slice(0, max - 1);
  const ende = schnitt.lastIndexOf(" ");
  return `${schnitt.slice(0, ende > max * 0.6 ? ende : schnitt.length).replace(/[,;:.\s]+$/, "")}…`;
}

function datumLang(iso) {
  if (!iso) return "";
  const d = new Date(`${String(iso).slice(0, 10)}T12:00:00Z`);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleDateString("de-DE", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
}

const STIMME = { yes: "Ja", no: "Nein", abstain: "Enthalten", no_show: "Nicht abgestimmt" };

/* ------------------------------------------------------------------------
 * Titel und Beschreibungen fuer Suchergebnisse
 *
 * Dieselben Muster stehen in der App (src/utils/seoTexte.ts im Dashboard),
 * weil Google die Seite auch mit JavaScript rendert und dann den Titel der
 * App sieht. Weichen beide ab, waehlt Google einen davon, und die Klickrate
 * misst nicht mehr, was hier steht. Aendern also immer an beiden Stellen.
 *
 * Grundsatz: vorne, wonach Leute suchen (Gesetz, Thema, Name), dahinter, was
 * sie hier bekommen. Beschreibungen beginnen mit der Zahl oder dem Ergebnis.
 * ---------------------------------------------------------------------- */

const MONATE = [
  "Januar", "Februar", "März", "April", "Mai", "Juni",
  "Juli", "August", "September", "Oktober", "November", "Dezember",
];

/** "Mai 2026" aus "2026-05-04". */
function monatJahr(iso) {
  const m = /^(\d{4})-(\d{2})/.exec(String(iso ?? ""));
  if (!m) return "";
  const monat = MONATE[Number(m[2]) - 1];
  return monat ? `${monat} ${m[1]}` : "";
}

const ZUSATZ_BESCHLUSSEMPFEHLUNG = /\s*\(Beschlussempfehlung\)\s*$/i;

/** Wie anzeigeTitel in der App: ohne den Zusatz "(Beschlussempfehlung)". */
function anzeigeTitel(titel) {
  return String(titel ?? "").replace(ZUSATZ_BESCHLUSSEMPFEHLUNG, "").trim();
}

function ueberBeschlussempfehlung(titel) {
  const t = String(titel ?? "");
  return ZUSATZ_BESCHLUSSEMPFEHLUNG.test(t) || /^\s*Beschlussempfehlung\b/i.test(t);
}

const WAHLPERIODE = /\s*\(Bundestag\s+2025\s*[-–]\s*2029\)\s*$/i;

/** Wie shortFraktionName in der App: "BÜNDNIS 90/DIE GRÜNEN (Bundestag 2025 - 2029)" wird "Grüne". */
function fraktionKurz(roh) {
  const s = String(roh ?? "").replace(/­/g, "").trim().replace(WAHLPERIODE, "").trim();
  const l = s.toLowerCase();
  if ((l.includes("bündnis") || l.includes("b90")) && l.includes("grün")) return "Grüne";
  if (l.includes("linke")) return "Die Linke";
  if (l.includes("cdu") || l.includes("csu")) return "CDU/CSU";
  if (/\bspd\b/.test(l)) return "SPD";
  if (/\bafd\b/.test(l)) return "AfD";
  if (l.includes("fraktionslos")) return "Fraktionslos";
  if (l.includes("ssw")) return "SSW";
  return s;
}

function ohneWahlperiode(s) {
  return String(s ?? "").replace(WAHLPERIODE, "").trim();
}

/** Wie wahlkreisKurz in der App: "92 - Köln I (Bundestag 2025 - 2029)" wird "Köln I (92)". */
function wahlkreisKurz(s) {
  const ohne = ohneWahlperiode(s);
  const m = /^(\d+)\s*-\s*(.+)$/.exec(ohne);
  return m ? `${m[2].trim()} (${m[1]})` : ohne;
}

// Wie kiText in der App: Markdown und Vorzeilen aus KI-Zusammenfassungen entfernen.
const KI_WORT = "(?:Kurzfassung|Zusammenfassung|Erkl(?:ä|ae)rung|Summary|Short summary|Brief summary|Overview)";
const KI_VORZEILE_FETT = new RegExp(`^\\s*(?:#{1,6}\\s*)?(?:\\*\\*|__)\\s*${KI_WORT}\\b[^*\\n]{0,60}?(?:\\*\\*|__)\\s*:?\\s*`, "i");
const KI_VORZEILE_ZEILE = new RegExp(`^\\s*(?:#{1,6}\\s*)?${KI_WORT}\\b[^\\n]{0,60}?:?[ \\t]*\\n+`, "i");

function kiText(roh) {
  let s = String(roh ?? "").trim();
  if (!s) return "";
  s = s.replace(KI_VORZEILE_FETT, "").replace(KI_VORZEILE_ZEILE, "");
  return s
    .replace(/^\s*#{1,6}\s+/gm, "")
    .replace(/\*\*(.+?)\*\*/gs, "$1")
    .replace(/__(.+?)__/gs, "$1")
    .replace(/^\s*[-*]\s+/gm, "")
    .replace(/\*\*/g, "")
    .replace(/[ \t]+\n/g, "\n")
    .replace(/\n{2,}/g, "\n")
    .replace(/\s*\n\s*/g, " ")
    .replace(/[ \t]{2,}/g, " ")
    .trim();
}

/** Laenge der Beschreibung: Google zeigt etwa 150 bis 160 Zeichen, mobil mehr. */
const BESCHREIBUNG_MAX = 200;

function zahlDe(n) {
  return Number(n || 0).toLocaleString("de-DE");
}

/** "Verfassungsschutz begrenzen (Änderungsantrag): So stimmten die Fraktionen" */
function titelAbstimmung(pollTitel) {
  return `${kuerzen(anzeigeTitel(pollTitel), 80)}: So stimmten die Fraktionen`;
}

/** Wie ergebnisWort in der App. */
function ergebnisAbstimmung({ pollTitel, angenommen, ja, nein }) {
  if (ueberBeschlussempfehlung(pollTitel)) {
    return ja > nein ? "Beschlussempfehlung angenommen" : "Beschlussempfehlung abgelehnt";
  }
  const an = angenommen == null ? ja > nein : Boolean(angenommen);
  return an ? "Angenommen" : "Abgelehnt";
}

/** "Abgelehnt am 4. Mai 2026 mit 180 zu 412 Stimmen. Wer wie stimmte, ... Kurztext" */
function beschreibungAbstimmung({ pollTitel, angenommen, ja, nein, datum, kurztext }) {
  const wort = ergebnisAbstimmung({ pollTitel, angenommen, ja, nein });
  const am = datum ? ` am ${datumLang(datum)}` : "";
  const kern = `${wort}${am} mit ${zahlDe(ja)} zu ${zahlDe(nein)} Stimmen. Wer wie stimmte, nach Fraktion und Abgeordneten.`;
  const zusatz = kiText(kurztext);
  return kuerzen(zusatz ? `${kern} ${zusatz}` : kern, BESCHREIBUNG_MAX);
}

/** "Futtermittelverordnung: Was sich ändert (Mai 2026)" */
function titelGesetz(name, datum) {
  const wann = monatJahr(datum);
  return `${kuerzen(name, 70)}: Was sich ändert${wann ? ` (${wann})` : ""}`;
}

/** "Änderung vom 4. Mai 2026: <Zusammenfassung>" */
function beschreibungGesetz({ name, datum, zusammenfassung }) {
  const text = kiText(zusammenfassung);
  const lang = datumLang(datum);
  if (text) return kuerzen(`${lang ? `Änderung vom ${lang}: ` : ""}${text}`, BESCHREIBUNG_MAX);
  return kuerzen(
    `Was sich am Gesetz ${name} geändert hat${lang ? `, Stand ${lang}` : ""}, mit Fundstelle und Wortlaut im Vergleich.`,
    BESCHREIBUNG_MAX
  );
}

/** "Alexander Arpaschi (AfD): Abstimmungen und Anfragen im Bundestag" */
function titelAbgeordnete(name, fraktion) {
  const f = fraktionKurz(fraktion);
  return `${name}${f ? ` (${f})` : ""}: Abstimmungen und Anfragen im Bundestag`;
}

/** Teilnahme aus allen Stimmen der Person, dann was die Seite bietet. */
function beschreibungAbgeordnete({ name, fraktion, teilgenommen, gesamt }) {
  const f = fraktionKurz(fraktion);
  const wer = `${name}${f ? ` (${f})` : ""}`;
  const teilnahme =
    gesamt > 0
      ? `${wer} hat an ${zahlDe(teilgenommen)} von ${zahlDe(gesamt)} namentlichen Abstimmungen im Bundestag teilgenommen. `
      : `${wer} im Bundestag. `;
  return kuerzen(
    `${teilnahme}Alle Stimmen, Abweichungen von der eigenen Fraktion und Kleine Anfragen auf einen Blick.`,
    BESCHREIBUNG_MAX
  );
}

const ORGANISATION = { "@id": "https://respublica.media/#organization" };
const VORSCHAUBILD = `${BASIS}/share-og-v3.png`;

/** Brotkrumen fuer Suchergebnisse: [["Start", "/"], ["Bundestag", "/bundestag"], ...] */
function brotkrumen(teile) {
  return {
    "@type": "BreadcrumbList",
    itemListElement: teile.map(([name, pfad], i) => ({
      "@type": "ListItem",
      position: i + 1,
      name,
      item: `${BASIS}${pfad}`,
    })),
  };
}

/**
 * Setzt die Angaben einer Seite in die index.html der App.
 * seite: { titel, beschreibung, pfad, inhalt (HTML), daten (JSON-LD) }
 */
function seiteEinsetzen(html, seite) {
  const voll = seite.titel.includes(MARKE) ? seite.titel : `${seite.titel} · ${MARKE}`;
  const url = `${BASIS}${seite.pfad}`;
  const ersetze = (h, muster, neu) => (muster.test(h) ? h.replace(muster, () => neu) : h);

  let h = html;
  h = ersetze(h, /<title>[\s\S]*?<\/title>/, `<title>${esc(voll)}</title>`);
  h = ersetze(
    h,
    /<meta\s+name="description"[\s\S]*?\/>/,
    `<meta name="description" content="${esc(seite.beschreibung)}" />`
  );
  h = ersetze(h, /<link\s+rel="canonical"[\s\S]*?\/>/, `<link rel="canonical" href="${esc(url)}" />`);
  h = ersetze(
    h,
    /<meta\s+property="og:title"[\s\S]*?\/>/,
    `<meta property="og:title" content="${esc(voll)}" />`
  );
  h = ersetze(
    h,
    /<meta\s+property="og:description"[\s\S]*?\/>/,
    `<meta property="og:description" content="${esc(seite.beschreibung)}" />`
  );
  h = ersetze(h, /<meta\s+property="og:url"[\s\S]*?\/>/, `<meta property="og:url" content="${esc(url)}" />`);
  h = ersetze(
    h,
    /<meta\s+property="og:type"[\s\S]*?\/>/,
    `<meta property="og:type" content="article" />`
  );

  if (seite.daten) {
    // "<" im JSON maskieren, damit kein Text den script-Block schliessen kann.
    const json = JSON.stringify(seite.daten).replace(/</g, "\\u003c");
    // data-seite: die App entfernt den Block, sobald jemand zu einer anderen
    // Seite wechselt (useSeo), sonst haengt er an der falschen Adresse.
    h = h.replace(
      "</head>",
      () => `    <script type="application/ld+json" data-seite="${esc(seite.pfad)}">${json}</script>\n  </head>`
    );
  }

  // Kerntext in #root. Nur wenn #root leer ist, sonst bleibt die Datei, wie sie ist.
  h = h.replace(/<div id="root">\s*<\/div>/, () => `<div id="root">${seite.inhalt}</div>`);
  return h;
}

const RAHMEN_ANFANG =
  '<main style="max-width:40rem;margin:2rem auto;padding:0 1rem;font-family:Georgia,serif;line-height:1.6">';
const RAHMEN_ENDE =
  '<p><a href="/bundestag">Alle Abstimmungen</a> · <a href="/gesetze">Gesetze</a> · <a href="/lobbyregister">Lobbyregister</a> · <a href="/">Start</a></p></main>';

async function seiteAbstimmung(pollId) {
  const pool = getPool();
  const [rows] = await pool.query(
    `SELECT partei, ja, nein, enthalten, abwesend, poll_titel, poll_datum
       FROM abstimmungen WHERE poll_id = ? ORDER BY partei`,
    [pollId]
  );
  if (!rows.length) return null;
  const [details] = await pool.query(
    `SELECT intro, angenommen,
            CASE WHEN kurztext_hash = SHA1(intro) THEN kurztext END AS kurztext
       FROM abstimmung_details WHERE poll_id = ?`,
    [pollId]
  );
  const d = details[0] || {};
  const rohTitel = String(rows[0].poll_titel || `Abstimmung ${pollId}`).trim();
  const thema = anzeigeTitel(rohTitel);
  const datum = formatDate(rows[0].poll_datum);
  const sum = (k) => rows.reduce((n, r) => n + (Number(r[k]) || 0), 0);
  const ja = sum("ja");
  const nein = sum("nein");
  const enth = sum("enthalten");
  const ergebnis = ergebnisAbstimmung({ pollTitel: rohTitel, angenommen: d.angenommen, ja, nein });
  const stimmen = `${ja} Ja, ${nein} Nein, ${enth} ${enth === 1 ? "Enthaltung" : "Enthaltungen"}`;
  const kern = `Namentliche Abstimmung im Bundestag${datum ? ` am ${datumLang(datum)}` : ""}: ${stimmen}. ${ergebnis}.`;
  const titel = titelAbstimmung(rohTitel);
  const beschreibung = beschreibungAbstimmung({
    pollTitel: rohTitel,
    angenommen: d.angenommen,
    ja,
    nein,
    datum,
    kurztext: d.kurztext,
  });
  const kurztext = kiText(d.kurztext);

  const zeilen = rows
    .map(
      (r) =>
        `<tr><th scope="row" style="text-align:left">${esc(fraktionKurz(r.partei))}</th><td>${Number(r.ja) || 0}</td><td>${Number(r.nein) || 0}</td><td>${Number(r.enthalten) || 0}</td><td>${Number(r.abwesend) || 0}</td></tr>`
    )
    .join("");
  const inhalt = [
    RAHMEN_ANFANG,
    `<h1>${esc(thema)}</h1>`,
    `<p>${esc(kern)}</p>`,
    kurztext ? `<p>${esc(kurztext)}</p>` : "",
    `<table><caption>So stimmten die Fraktionen</caption><thead><tr><th></th><th>Ja</th><th>Nein</th><th>Enthalten</th><th>Nicht abgestimmt</th></tr></thead><tbody>${zeilen}</tbody></table>`,
    d.intro ? `<p>${esc(kuerzen(d.intro, 1500))}</p>` : "",
    RAHMEN_ENDE,
  ].join("");

  const url = `${BASIS}/bundestag/${pollId}`;
  return {
    titel,
    beschreibung,
    pfad: `/bundestag/${pollId}`,
    inhalt,
    daten: {
      "@context": "https://schema.org",
      "@graph": [
        {
          "@type": "Article",
          "@id": `${url}#artikel`,
          headline: kuerzen(titel, 110),
          description: beschreibung,
          ...(datum ? { datePublished: datum, dateModified: datum } : {}),
          inLanguage: "de",
          image: VORSCHAUBILD,
          mainEntityOfPage: url,
          author: ORGANISATION,
          publisher: ORGANISATION,
          isAccessibleForFree: true,
          about: { "@type": "Thing", name: thema },
        },
        brotkrumen([
          ["Start", "/"],
          ["Bundestag", "/bundestag"],
          [kuerzen(thema, 80), `/bundestag/${pollId}`],
        ]),
      ],
    },
  };
}

async function seiteAbgeordnete(awId) {
  const pool = getPool();
  const [rows] = await pool.query(
    `SELECT name, fraktion, wahlkreis, foto_url FROM abgeordnete WHERE aw_id = ? LIMIT 1`,
    [awId]
  );
  if (!rows.length) return null;
  const p = rows[0];
  const [stimmen] = await pool.query(
    `SELECT v.poll_id, v.vote, a.poll_titel, a.poll_datum
       FROM votes v
       JOIN (SELECT poll_id, MAX(poll_titel) AS poll_titel, MAX(poll_datum) AS poll_datum
               FROM abstimmungen GROUP BY poll_id) a ON a.poll_id = v.poll_id
      WHERE v.mandate_id = ?
      ORDER BY a.poll_datum DESC, v.poll_id DESC
      LIMIT 40`,
    [awId]
  );
  // Dieselbe Zaehlung wie die App (alle Stimmen der Person, auch "nicht abgestimmt")
  const [bilanz] = await pool.query(
    `SELECT vote, COUNT(*) AS n FROM votes WHERE mandate_id = ? GROUP BY vote`,
    [awId]
  );
  let gesamt = 0;
  let abwesend = 0;
  for (const b of bilanz) {
    gesamt += Number(b.n) || 0;
    if (b.vote === "no_show") abwesend += Number(b.n) || 0;
  }

  const name = String(p.name || "").trim() || `Abgeordnete ${awId}`;
  const fraktion = fraktionKurz(p.fraktion);
  const wahlkreis = wahlkreisKurz(p.wahlkreis);
  const zusatz = [fraktion, wahlkreis ? `Wahlkreis ${wahlkreis}` : ""].filter(Boolean).join(", ");
  const titel = titelAbgeordnete(name, p.fraktion);
  const beschreibung = beschreibungAbgeordnete({
    name,
    fraktion: p.fraktion,
    teilgenommen: gesamt - abwesend,
    gesamt,
  });
  const liste = stimmen
    .map(
      (s) =>
        `<li><a href="/bundestag/${Number(s.poll_id)}">${esc(anzeigeTitel(s.poll_titel))}</a>${s.poll_datum ? `, ${esc(datumLang(formatDate(s.poll_datum)))}` : ""}: ${esc(STIMME[s.vote] || "")}</li>`
    )
    .join("");
  const inhalt = [
    RAHMEN_ANFANG,
    `<h1>${esc(name)}${fraktion ? ` (${esc(fraktion)})` : ""}</h1>`,
    zusatz ? `<p>${esc(zusatz)}</p>` : "",
    `<p>${esc(beschreibung)}</p>`,
    liste ? `<h2>Letzte namentliche Abstimmungen</h2><ul>${liste}</ul>` : "",
    `<p><a href="/kleine-anfragen?abgeordneter=${Number(awId)}">Kleine Anfragen von ${esc(name)}</a></p>`,
    '<p><a href="/bundestag?ansicht=abgeordnete">Alle Abgeordneten</a></p>',
    RAHMEN_ENDE,
  ].join("");

  const url = `${BASIS}/bundestag/abgeordnete/${awId}`;
  return {
    titel,
    beschreibung,
    pfad: `/bundestag/abgeordnete/${awId}`,
    inhalt,
    daten: {
      "@context": "https://schema.org",
      "@graph": [
        {
          "@type": "ProfilePage",
          "@id": `${url}#seite`,
          url,
          name: titel,
          description: beschreibung,
          inLanguage: "de",
          publisher: ORGANISATION,
          mainEntity: {
            "@type": "Person",
            name,
            jobTitle: "Mitglied des Deutschen Bundestages",
            ...(p.foto_url ? { image: String(p.foto_url) } : {}),
            ...(fraktion && fraktion !== "Fraktionslos"
              ? { memberOf: { "@type": "Organization", name: `Fraktion ${fraktion} im Bundestag` } }
              : {}),
          },
        },
        brotkrumen([
          ["Start", "/"],
          ["Bundestag", "/bundestag"],
          ["Abgeordnete", "/bundestag?ansicht=abgeordnete"],
          [name, `/bundestag/abgeordnete/${awId}`],
        ]),
      ],
    },
  };
}

async function seiteGesetz(id) {
  const [rows] = await getPool().query(
    `SELECT a.id, a.datum, a.zusammenfassung, a.kontext, a.bgbl_referenz, a.poll_id,
            COALESCE(NULLIF(TRIM(g.titel_offiziell), ''), NULLIF(TRIM(g.name), ''), g.kuerzel) AS name,
            g.kuerzel, g.amtliche_abkuerzung
       FROM aenderungen a
       INNER JOIN gesetze g ON g.id = a.gesetz_id
      WHERE a.id = ? LIMIT 1`,
    [id]
  );
  if (!rows.length) return null;
  const r = rows[0];
  const datum = formatDate(r.datum);
  const name = String(r.name || r.kuerzel || `Gesetz ${id}`).trim();
  const titel = titelGesetz(name, datum);
  const beschreibung = beschreibungGesetz({ name, datum, zusammenfassung: r.zusammenfassung });
  const zusammenfassung = kiText(r.zusammenfassung);
  const inhalt = [
    RAHMEN_ANFANG,
    `<h1>${esc(name)}: Was sich ändert</h1>`,
    `<p>Änderung${datum ? ` vom ${esc(datumLang(datum))}` : ""}${r.bgbl_referenz ? `, ${esc(r.bgbl_referenz)}` : ""}</p>`,
    zusammenfassung ? `<p>${esc(zusammenfassung)}</p>` : "",
    r.kontext ? `<p>${esc(kuerzen(kiText(r.kontext), 1500))}</p>` : "",
    r.poll_id ? `<p><a href="/bundestag/${Number(r.poll_id)}">Namentliche Abstimmung dazu</a></p>` : "",
    RAHMEN_ENDE,
  ].join("");

  const url = `${BASIS}/gesetze/${id}`;
  const abk = String(r.amtliche_abkuerzung || r.kuerzel || "").trim();
  return {
    titel,
    beschreibung,
    pfad: `/gesetze/${id}`,
    inhalt,
    daten: {
      "@context": "https://schema.org",
      "@graph": [
        {
          "@type": "Article",
          "@id": `${url}#artikel`,
          headline: kuerzen(titel, 110),
          description: beschreibung,
          ...(datum ? { datePublished: datum, dateModified: datum } : {}),
          inLanguage: "de",
          image: VORSCHAUBILD,
          mainEntityOfPage: url,
          author: ORGANISATION,
          publisher: ORGANISATION,
          isAccessibleForFree: true,
          // Worum es geht: das geaenderte Gesetz. legislationChanged bewusst
          // nicht, die Aenderung selbst hat in der Datenbank keinen eigenen Namen.
          about: {
            "@type": "Legislation",
            name,
            ...(abk ? { alternateName: abk } : {}),
            legislationJurisdiction: "DE",
            legislationType: /verordnung/i.test(name) ? "Verordnung" : "Gesetz",
          },
          ...(r.bgbl_referenz ? { citation: String(r.bgbl_referenz) } : {}),
        },
        brotkrumen([
          ["Start", "/"],
          ["Gesetze", "/gesetze"],
          [kuerzen(name, 80), `/gesetze/${id}`],
        ]),
      ],
    },
  };
}

/** Pfad der App auf die passende Seite abbilden. null: keine Einzelseite. */
async function seiteFuerPfad(pfad) {
  let m = /^\/bundestag\/(\d{1,9})\/?$/.exec(pfad);
  if (m) return seiteAbstimmung(Number(m[1]));
  m = /^\/bundestag\/abgeordnete\/(\d{1,9})\/?$/.exec(pfad);
  if (m) return seiteAbgeordnete(Number(m[1]));
  m = /^\/(?:gesetze|gesetzgebung)\/(\d{1,9})\/?$/.exec(pfad);
  if (m) return seiteGesetz(Number(m[1]));
  return null;
}

router.get(
  "/seiten/html",
  asyncHandler(async (req, res) => {
    const pfad = typeof req.query.pfad === "string" ? req.query.pfad : "";
    const html = indexHtml();
    if (!html) {
      // Ohne index.html der App gibt es nichts einzusetzen. nginx liefert
      // dann die statische Datei selbst aus.
      res.status(503).json({ error: "index.html der App nicht lesbar" });
      return;
    }
    const seite = await seiteFuerPfad(pfad);
    if (!seite) {
      res.status(404).json({ error: "Nicht gefunden" });
      return;
    }
    res.set("Content-Type", "text/html; charset=utf-8");
    // Wie die index.html der App: nie zwischenspeichern, sonst zeigt sie nach
    // einem Deploy auf Skripte, die es nicht mehr gibt.
    res.set("Cache-Control", "no-store, no-cache, must-revalidate");
    res.send(seiteEinsetzen(html, seite));
  })
);

const FESTE_SEITEN = [
  ["/", "daily", "1.0"],
  ["/bundestag", "daily", "0.9"],
  ["/wahlen", "weekly", "0.9"],
  ["/wahlen/umfragen", "daily", "0.9"],
  ["/wahlen/kandidaturen", "weekly", "0.8"],
  ["/gesetze", "daily", "0.9"],
  ["/kleine-anfragen", "daily", "0.8"],
  ["/lobbyregister", "weekly", "0.8"],
  ["/eu-recht", "weekly", "0.7"],
  ["/europa", "daily", "0.7"],
  ["/europa/strom", "daily", "0.8"],
  ["/europa/vergleich", "daily", "0.6"],
  ["/europa/parlament", "daily", "0.8"],
  ["/weltkarte", "monthly", "0.6"],
  ["/demokratie", "monthly", "0.6"],
  ["/versammlungen", "weekly", "0.6"],
  ["/quellen", "monthly", "0.4"],
];

let sitemapPuffer = { zeit: 0, xml: null };

async function sitemapXml() {
  const pool = getPool();
  const heute = new Date().toISOString().slice(0, 10);
  const eintraege = FESTE_SEITEN.map(([pfad, freq, prio]) => ({ pfad, lastmod: heute, freq, prio }));

  const [polls] = await pool.query(
    `SELECT poll_id, MAX(poll_datum) AS datum FROM abstimmungen
      WHERE poll_id IS NOT NULL GROUP BY poll_id ORDER BY datum DESC`
  );
  for (const p of polls) {
    eintraege.push({ pfad: `/bundestag/${p.poll_id}`, lastmod: formatDate(p.datum), freq: "monthly", prio: "0.7" });
  }

  const [personen] = await pool.query(
    `SELECT aw_id, updated_at FROM abgeordnete
      WHERE aw_id IS NOT NULL AND parliament_period = ? AND typ = 'mandat'
      ORDER BY aw_id`,
    [BUNDESTAG_PERIOD]
  );
  for (const p of personen) {
    eintraege.push({
      pfad: `/bundestag/abgeordnete/${p.aw_id}`,
      lastmod: formatDate(p.updated_at),
      freq: "weekly",
      prio: "0.6",
    });
  }

  // Nur Aenderungen mit Zusammenfassung: ohne Text waere die Seite fuer
  // Suchende leer und zieht den Rest herunter.
  const [gesetze] = await pool.query(
    `SELECT id, datum FROM aenderungen
      WHERE zusammenfassung IS NOT NULL AND TRIM(zusammenfassung) <> ''
      ORDER BY datum DESC, id DESC LIMIT ?`,
    [Math.max(0, SITEMAP_HOECHSTENS - eintraege.length)]
  );
  for (const g of gesetze) {
    eintraege.push({ pfad: `/gesetze/${g.id}`, lastmod: formatDate(g.datum), freq: "yearly", prio: "0.5" });
  }

  const urls = eintraege
    .slice(0, SITEMAP_HOECHSTENS)
    .map(
      (e) =>
        `  <url><loc>${esc(BASIS + e.pfad)}</loc>${e.lastmod ? `<lastmod>${e.lastmod}</lastmod>` : ""}<changefreq>${e.freq}</changefreq><priority>${e.prio}</priority></url>`
    )
    .join("\n");
  return `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls}\n</urlset>\n`;
}

router.get(
  "/seiten/sitemap.xml",
  asyncHandler(async (_req, res) => {
    const jetzt = Date.now();
    if (!sitemapPuffer.xml || jetzt - sitemapPuffer.zeit > SITEMAP_HALTBARKEIT_MS) {
      sitemapPuffer = { zeit: jetzt, xml: await sitemapXml() };
    }
    res.set("Content-Type", "application/xml; charset=utf-8");
    res.set("Cache-Control", "public, max-age=3600");
    res.send(sitemapPuffer.xml);
  })
);

module.exports = router;
module.exports.seiteEinsetzen = seiteEinsetzen;
module.exports.kuerzen = kuerzen;
module.exports.seiteFuerPfad = seiteFuerPfad;
module.exports.texte = {
  titelAbstimmung,
  beschreibungAbstimmung,
  titelGesetz,
  beschreibungGesetz,
  titelAbgeordnete,
  beschreibungAbgeordnete,
  fraktionKurz,
  monatJahr,
  kiText,
};
