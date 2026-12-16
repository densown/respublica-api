"use strict";

// Einsetzen von Titel, Beschreibung und Kerntext in die index.html der App.
// Ohne Datenbank: geprueft wird nur die Textarbeit.

const test = require("node:test");
const assert = require("node:assert");

const { seiteEinsetzen, kuerzen } = require("../routes/seiten");

const INDEX = `<!doctype html>
<html lang="de">
  <head>
    <title>Res.Publica · Politische Daten nachprüfbar</title>
    <meta
      name="description"
      content="Allgemein."
    />
    <link rel="canonical" href="https://app.respublica.media/" />
    <meta property="og:type" content="website" />
    <meta property="og:title" content="Res.Publica · Politische Daten nachprüfbar" />
    <meta
      property="og:description"
      content="Allgemein."
    />
    <meta property="og:url" content="https://app.respublica.media/" />
    <meta property="og:image" content="https://app.respublica.media/share-og-v3.png" />
  </head>
  <body>
    <div id="root"></div>
    <script type="module" src="/assets/index-abc.js"></script>
  </body>
</html>`;

const SEITE = {
  titel: 'Wohngeld "Plus" <2027>',
  beschreibung: "310 Ja, 250 Nein & 3 Enthaltungen.",
  pfad: "/bundestag/6773",
  inhalt: "<main><h1>Wohngeld</h1></main>",
  daten: { "@type": "Article", headline: "</script><script>alert(1)" },
};

test("setzt Titel, Beschreibung, Canonical und Vorschau-Angaben", () => {
  const h = seiteEinsetzen(INDEX, SEITE);
  assert.match(h, /<title>Wohngeld &quot;Plus&quot; &lt;2027&gt; · Res\.Publica<\/title>/);
  assert.match(h, /<meta name="description" content="310 Ja, 250 Nein &amp; 3 Enthaltungen\." \/>/);
  assert.match(h, /<link rel="canonical" href="https:\/\/app\.respublica\.media\/bundestag\/6773" \/>/);
  assert.match(h, /<meta property="og:url" content="https:\/\/app\.respublica\.media\/bundestag\/6773" \/>/);
  assert.match(h, /<meta property="og:type" content="article" \/>/);
  assert.ok(!h.includes("Allgemein."));
  // Bild und Skript der App bleiben unangetastet
  assert.ok(h.includes("share-og-v3.png"));
  assert.ok(h.includes('<script type="module" src="/assets/index-abc.js"></script>'));
});

test("Kerntext steht in #root, JSON-LD kann den script-Block nicht schliessen", () => {
  const h = seiteEinsetzen(INDEX, SEITE);
  assert.ok(h.includes('<div id="root"><main><h1>Wohngeld</h1></main></div>'));
  assert.ok(h.includes('<script type="application/ld+json" data-seite='));
  assert.ok(!h.includes("</script><script>alert(1)"));
  assert.ok(h.includes("\\u003c/script>"));
});

test("Dollarzeichen im Text bleiben woertlich", () => {
  const h = seiteEinsetzen(INDEX, { ...SEITE, titel: "Kosten $1 und $&", beschreibung: "$' $`" });
  assert.ok(h.includes("<title>Kosten $1 und $&amp; · Res.Publica</title>"));
});

test("kuerzen schneidet an Wortgrenzen", () => {
  assert.strictEqual(kuerzen("kurz", 10), "kurz");
  const k = kuerzen("Der Bundestag hat über das Gesetz namentlich abgestimmt", 30);
  assert.ok(k.length <= 30);
  assert.ok(k.endsWith("…"));
  assert.ok(!/\s…$/.test(k));
});

// Titel und Beschreibungen fuer Suchergebnisse. Dieselben Erwartungen stehen
// im Dashboard (src/utils/seoTexte.ts), beide Seiten muessen gleich bleiben.
const { texte } = require("../routes/seiten");

test("Gesetz: Name vorne, Monat hinten, Beschreibung mit Datum und ohne Markdown", () => {
  assert.strictEqual(
    texte.titelGesetz("Futtermittelverordnung", "2026-05-04"),
    "Futtermittelverordnung: Was sich ändert (Mai 2026)"
  );
  assert.strictEqual(texte.titelGesetz("Futtermittelverordnung", null), "Futtermittelverordnung: Was sich ändert");
  const b = texte.beschreibungGesetz({
    name: "Futtermittelverordnung",
    datum: "2026-05-04",
    zusammenfassung: "**Kurzfassung (2-3 Sätze):** Neue **Grenzwerte** für Zusatzstoffe.",
  });
  assert.strictEqual(b, "Änderung vom 4. Mai 2026: Neue Grenzwerte für Zusatzstoffe.");
});

test("Abstimmung: Thema vorne, Ergebnis mit Zahlen zuerst", () => {
  assert.strictEqual(
    texte.titelAbstimmung("Neue Befugnisse des Verfassungsschutzes begrenzen (Änderungsantrag)"),
    "Neue Befugnisse des Verfassungsschutzes begrenzen (Änderungsantrag): So stimmten die Fraktionen"
  );
  assert.strictEqual(texte.titelAbstimmung("Wohngeld (Beschlussempfehlung)"), "Wohngeld: So stimmten die Fraktionen");
  const b = texte.beschreibungAbstimmung({
    pollTitel: "Antrag X",
    angenommen: false,
    ja: 180,
    nein: 412,
    datum: "2026-05-04",
    kurztext: "Der Antrag wollte X.",
  });
  assert.strictEqual(
    b,
    "Abgelehnt am 4. Mai 2026 mit 180 zu 412 Stimmen. Wer wie stimmte, nach Fraktion und Abgeordneten. Der Antrag wollte X."
  );
  assert.ok(b.length <= 200);
  // Beschlussempfehlung: Ergebnis aus den Stimmen, nicht aus "angenommen"
  assert.match(
    texte.beschreibungAbstimmung({ pollTitel: "Y (Beschlussempfehlung)", angenommen: false, ja: 445, nein: 138, datum: null }),
    /^Beschlussempfehlung angenommen mit 445 zu 138 Stimmen\./
  );
});

test("Abgeordnete: Name, kurze Fraktion, Teilnahme", () => {
  assert.strictEqual(
    texte.titelAbgeordnete("Alexander Arpaschi", "AfD (Bundestag 2025 - 2029)"),
    "Alexander Arpaschi (AfD): Abstimmungen und Anfragen im Bundestag"
  );
  assert.strictEqual(texte.fraktionKurz("BÜNDNIS 90/DIE GRÜNEN (Bundestag 2025 - 2029)"), "Grüne");
  assert.strictEqual(
    texte.beschreibungAbgeordnete({ name: "A B", fraktion: "SPD", teilgenommen: 1210, gesamt: 1250 }),
    "A B (SPD) hat an 1.210 von 1.250 namentlichen Abstimmungen im Bundestag teilgenommen. Alle Stimmen, Abweichungen von der eigenen Fraktion und Kleine Anfragen auf einen Blick."
  );
});

test("JSON-LD traegt die Adresse der Seite, damit die App ihn beim Wechsel entfernt", () => {
  const h = seiteEinsetzen(INDEX, SEITE);
  assert.ok(h.includes('<script type="application/ld+json" data-seite="/bundestag/6773">'));
});
