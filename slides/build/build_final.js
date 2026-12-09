// Final presentation deck (16 slides, advisor memo Section 8, AI step = local Ollama over MongoDB MCP).
// Every number comes from final_numbers.json; null values render as red [[key]] placeholders.
// Charts read data/eda/*.csv; a missing file becomes a dashed "pending" box.
// Rebuild:  node slides/build/build_final.js            -> slides/Final_Presentation.pptx
// Render :  powershell -File slides/build/render_final.ps1   (PDF + PNG per slide in slides/build/render_final/)
const path = require("path");
const fs = require("fs");
const pptxgen = require("pptxgenjs");
const { applyTheme } = require("./apply_theme.js");

const ROOT = path.join(__dirname, "..", "..");
const N = JSON.parse(fs.readFileSync(process.env.FINAL_NUMBERS || path.join(__dirname, "final_numbers.json"), "utf8"));
const EDA = path.join(ROOT, "data", "eda");
const ARCH_PNG = path.join(ROOT, "docs", "architecture.png");
const OUT = path.join(__dirname, "..", process.env.DECK_NAME || "Final_Presentation.pptx");

const THEME = {
  name: "Follow the Money",
  headFontFace: "Arial",
  bodyFontFace: "Calibri",
  colors: {
    dk1: "0F1B2D", lt1: "FFFFFF", dk2: "3A4A5E", lt2: "EEF2F6",
    accent1: "E4A11B", accent2: "1F7A8C", accent3: "C2412D", accent4: "5B6B80",
    accent5: "9FB3C8", accent6: "2E3E55", hlink: "1F7A8C", folHlink: "5B6B80",
  },
};
const HEX = { navy: "0F1B2D", slate: "3A4A5E", card: "EEF2F6", gold: "E4A11B", teal: "1F7A8C",
  tealData: "00869C", red: "C2412D", muted: "5B6B80", grid: "E3E8EE", white: "FFFFFF", tint: "E3F1F3" };

// ---------- numbers ----------
const missing = new Set();
const fmt = (v) => (typeof v === "number" ? (Number.isInteger(v) ? v.toLocaleString("en-US") : String(v)) : String(v));
const has = (k) => N[k] !== null && N[k] !== undefined;
const val = (k) => (has(k) ? fmt(N[k]) : (missing.add(k), `[[${k}]]`));
// template "text {key} text" -> text runs; placeholders red and bold
const R = (tpl, o = {}) => String(tpl).split(/(\{\w+\})/).filter((p) => p !== "").map((p) => {
  const m = p.match(/^\{(\w+)\}$/);
  if (!m) return { text: p, options: Object.assign({}, o) };
  return { text: val(m[1]), options: Object.assign({}, o, has(m[1]) ? {} : { color: HEX.red, bold: true }) };
});
const P = (tpl) => String(tpl).replace(/\{(\w+)\}/g, (_, k) => val(k));        // plain text (notes)
// paragraphs: [{t, bullet, bold, color, size}] -> runs with breakLine on each paragraph's last run
const paras = (list) => list.flatMap((p, i) => {
  const runs = R(p.t, Object.assign({}, p.bold ? { bold: true } : {}, p.color ? { color: p.color } : {}, p.size ? { fontSize: p.size } : {}));
  if (p.bullet) runs[0].options.bullet = { indent: 12 };
  if (i < list.length - 1) runs[runs.length - 1].options.breakLine = true;
  return runs;
});

// ---------- CSV ----------
const readCsv = (file) => {
  const f = path.join(EDA, file);
  if (!fs.existsSync(f)) return null;
  const [head, ...rows] = fs.readFileSync(f, "utf8").trim().split(/\r?\n/);
  const cols = head.split(",");
  return rows.map((r) => { const v = r.split(","); return Object.fromEntries(cols.map((c, i) => [c, v[i]])); });
};

// ---------- deck ----------
const pres = new pptxgen();
pres.layout = "LAYOUT_16x9"; // 10 x 5.625 in
pres.theme = { headFontFace: THEME.headFontFace, bodyFontFace: THEME.bodyFontFace };
pres.title = "Follow the Money: Final Presentation";
pres.author = "Lam Tran";
const C = pres.SchemeColor;

pres.defineSlideMaster({
  title: "TITLE_DARK",
  background: { color: C.text1 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.55, y: 0.9, w: 5.7, h: 2.3, fontFace: "Arial",
        fontSize: 28, bold: true, color: C.background1, valign: "bottom", align: "left", margin: 0 }, text: "" } },
    { placeholder: { options: { name: "body", type: "body", x: 0.55, y: 3.35, w: 5.8, h: 0.6, fontSize: 15,
        color: C.accent5, align: "left", valign: "top", margin: 0 }, text: "" } },
  ],
});
pres.defineSlideMaster({
  title: "CONTENT",
  background: { color: C.background1 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.5, y: 0.22, w: 9.0, h: 0.82, fontFace: "Arial",
        fontSize: 20, bold: true, color: C.text1, valign: "middle", align: "left", margin: 0 }, text: "" } },
  ],
  slideNumber: { x: 9.05, y: 5.28, w: 0.45, h: 0.25, fontSize: 9, color: HEX.muted, align: "right" },
});

const T = (s, text, o) => s.addText(typeof text === "string" ? R(text) : text,
  Object.assign({ isTextBox: true, margin: 0, fontSize: 14, color: C.text1 }, o));
const card = (s, x, y, w, h, name, fill) =>
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, fill: { color: fill || C.background2 }, line: { type: "none" },
    rectRadius: 0.08, objectName: name });
const isPending = (tpl) => [...String(tpl).matchAll(/\{(\w+)\}/g)].some((m) => !has(m[1]));
const stat = (s, x, y, big, label, o = {}) => {
  const size = isPending(big) ? Math.min(o.size || 30, 16) : (o.size || 30);
  T(s, R(big, { fontFace: "Arial", bold: true }), { x, y, w: o.w || 2.8, h: o.bh || 0.6, fontSize: size,
    bold: true, color: o.color || C.text1, valign: "bottom" });
  T(s, label, { x, y: y + (o.bh || 0.6) + 0.04, w: o.w || 2.8, h: o.lh || 0.5, fontSize: o.lsize || 12, color: C.text2, valign: "top" });
};
const source = (s, text) => T(s, text, { x: 0.5, y: 5.05, w: 8.4, h: 0.3, fontSize: 9.5, color: C.accent4 });
const title = (s, tpl) => s.addText(R(tpl), { placeholder: "title" });
const notes = (s, timing, tpl) => s.addNotes(`[${timing}]\n` + P(tpl));
const pending = (s, x, y, w, h, msg) => {
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, fill: { color: "FBF7F6" }, rectRadius: 0.06,
    line: { color: HEX.red, width: 1, dashType: "dash" }, objectName: "pending chart" });
  T(s, R(msg), { x: x + 0.2, y: y + 0.15, w: w - 0.4, h: h - 0.3, fontSize: 12, color: HEX.red, align: "center", valign: "middle" });
};
const chartBase = () => ({
  catAxisLabelColor: HEX.slate, valAxisLabelColor: HEX.slate, catAxisLabelFontFace: "+mn-lt",
  valAxisLabelFontFace: "+mn-lt", catAxisLabelFontSize: 10.5, valAxisLabelFontSize: 10,
  valGridLine: { color: HEX.grid, size: 0.75 }, catGridLine: { style: "none" },
  catAxisLineShow: true, valAxisLineShow: false, catAxisLineColor: HEX.grid,
  titleFontFace: "+mn-lt", titleFontSize: 12, titleColor: HEX.slate, showTitle: true,
  dataLabelFontFace: "+mn-lt", dataLabelFontSize: 10, dataLabelColor: HEX.slate,
  catAxisTitleFontFace: "+mn-lt", catAxisTitleColor: HEX.slate, catAxisTitleFontSize: 10.5,
});
const arrow = (s, x1, y1, x2, y2, col) => s.addShape(pres.shapes.LINE, {
  x: Math.min(x1, x2), y: Math.min(y1, y2), w: Math.abs(x2 - x1) || 0.001, h: Math.abs(y2 - y1) || 0.001,
  flipH: x2 < x1, flipV: y2 < y1, line: { color: col || HEX.muted, width: 1.25, endArrowType: "triangle" } });
// simple table: rows of strings (templates); first row is the header
const table = (s, rows, o) => {
  const body = rows.map((r, i) => r.map((c) => ({
    text: R(c, i === 0 ? { bold: true, color: HEX.white } : {}),
    options: { fill: { color: i === 0 ? HEX.navy : (i % 2 ? HEX.white : HEX.card) }, color: HEX.navy,
      fontSize: o.fontSize || 10, valign: "middle", margin: [2, 4, 2, 4] },
  })));
  s.addTable(body, Object.assign({ border: { type: "solid", pt: 0.5, color: HEX.grid }, fontFace: "Calibri" }, o));
};

// =====================================================================================
// 1. Title
pres.addSection({ title: "Problem" });
let s = pres.addSlide({ masterName: "TITLE_DARK", sectionTitle: "Problem" });
title(s, "Graph scoring flagged Bybit laundering wallets {lead_days} days before the FBI list");
s.addText("Follow the Money: real-time wallet risk scoring on Ethereum", { placeholder: "body" });
T(s, "Lam Tran", { x: 0.55, y: 4.25, w: 4, h: 0.35, fontSize: 18, bold: true, color: C.background1 });
T(s, "Scalable Data Systems & AI Pipelines  |  " + N.deck_date, { x: 0.55, y: 4.6, w: 5.5, h: 0.3, fontSize: 13, color: C.accent5 });
{
  const nodes = [[7.75, 1.05, 0.72, C.accent3], [6.85, 2.15, 0.44, C.accent1], [7.9, 2.65, 0.37, C.accent1],
    [8.65, 1.95, 0.44, C.accent1], [6.45, 3.35, 0.26, C.accent2], [7.15, 3.75, 0.26, C.accent2],
    [8.3, 3.6, 0.26, C.accent2], [9.05, 2.95, 0.26, C.accent2]];
  [[0, 1], [0, 2], [0, 3], [1, 4], [1, 5], [2, 5], [2, 6], [3, 6], [3, 7]].forEach(([a, b]) => {
    const [x1, y1, r1] = nodes[a], [x2, y2, r2] = nodes[b];
    const ax = x1 + r1 / 2, ay = y1 + r1 / 2, bx = x2 + r2 / 2, by = y2 + r2 / 2;
    s.addShape(pres.shapes.LINE, { x: Math.min(ax, bx), y: Math.min(ay, by), w: Math.abs(bx - ax) || 0.001,
      h: Math.abs(by - ay), flipH: bx < ax, line: { color: C.accent4, width: 1 } });
  });
  nodes.forEach(([x, y, d, col], i) => s.addShape(pres.shapes.OVAL, { x, y, w: d, h: d, fill: { color: col },
    line: { type: "none" }, objectName: `motif node ${i}` }));
  T(s, [{ text: "Seed   ", options: { color: C.accent3 } }, { text: "Hop 1   ", options: { color: C.accent1 } },
    { text: "Hop 2", options: { color: C.accent2 } }], { x: 6.7, y: 4.3, w: 2.6, h: 0.3, fontSize: 12, bold: true, align: "center" });
}
notes(s, "0:00-0:20 | 20 s", "This is Follow the Money. I built a pipeline that scores Ethereum wallets for laundering risk in real time. The headline: seeded with the Bybit exploiter alone, graph scoring flagged the laundering wallets {lead_days} days before the FBI published its list. Problem, data, architecture, analysis, results, then a live demo.");

// =====================================================================================
// 2. Problem
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Problem" });
title(s, "Exchanges screen deposits against lists, and the Bybit funds reached 7,161 wallets no list named");
T(s, "Exchanges check each deposit against lists of known illicit wallets. Laundered funds pass through new wallets first, so the depositing wallet is rarely listed.",
  { x: 0.5, y: 1.15, w: 9.0, h: 0.55, fontSize: 14, color: C.text2, valign: "top" });
{
  const chain = [["Listed wallet", "FBI / OFAC / scam list", C.accent3, "List match: yes"], ["Hop 1", "new wallet", C.accent1, "List match: no"],
    ["Hop 2", "new wallet", C.accent2, "List match: no"], ["Exchange deposit", "credit, hold or report", C.text1, "Decision point"]];
  chain.forEach(([h, sub, col, verdict], i) => {
    const x = 0.75 + i * 2.25, y = 1.95;
    s.addShape(pres.shapes.OVAL, { x: x + 0.5, y, w: 0.7, h: 0.7, fill: { color: col }, line: { type: "none" }, objectName: `chain ${h}` });
    T(s, h, { x: x - 0.2, y: y + 0.8, w: 2.15, h: 0.3, fontSize: 14, bold: true, align: "center" });
    T(s, sub, { x: x - 0.2, y: y + 1.1, w: 2.15, h: 0.28, fontSize: 12, color: C.text2, align: "center" });
    T(s, verdict, { x: x - 0.2, y: y + 1.4, w: 2.15, h: 0.28, fontSize: 12, bold: true, align: "center", color: C.text2 });
    if (i < chain.length - 1) arrow(s, x + 1.28, y + 0.35, x + 2.67, y + 0.35);
  });
}
stat(s, 0.5, 3.75, "{wallets_2hop}", "wallets within 2 hops of the Bybit seeds, Feb 21 - Mar 10 2025", { w: 2.8 });
stat(s, 3.6, 3.75, "{listed_of_2hop}", "of them on the FBI, OFAC or ScamSniffer lists", { w: 2.6 });
stat(s, 6.5, 3.75, "{hop1_unlisted_eth_eq}", "ETH-eq received by unlisted hop-1 wallets", { w: 3.0 });
source(s, "Sources: findings F10, F21; FBI IC3 PSA I-022625-PSA.");
notes(s, "0:20-0:45 | 25 s", "Exchanges screen each deposit against lists of known bad addresses. Laundered money moves through new wallets first. In February 2025, Lazarus stole about 1.5 billion dollars from Bybit. Within two hops, the funds reached {wallets_2hop} wallets. {listed_of_2hop} of them are on the FBI, OFAC or ScamSniffer lists. Unlisted hop-1 wallets received {hop1_unlisted_eth_eq} ETH-equivalent. Exact-match screening flags none of it.");

// =====================================================================================
// 3. Audience and stakes
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Problem" });
title(s, "A compliance analyst needs a short ranked queue with reasons, within seconds of a deposit");
{
  const cards = [["Who", "AML and sanctions analysts at exchanges, custodians and payment apps."],
    ["Decision", "Credit, hold or report each deposit, in seconds."],
    ["Need", "A ranked queue of risky wallets, a reason per alert, few false freezes."]];
  cards.forEach(([h, b], i) => {
    const x = 0.5 + i * 3.08;
    card(s, x, 1.2, 2.85, 1.55, `stakes ${h}`);
    T(s, h, { x: x + 0.2, y: 1.32, w: 2.45, h: 0.35, fontSize: 15, bold: true, color: C.accent2 });
    T(s, b, { x: x + 0.2, y: 1.72, w: 2.45, h: 0.95, fontSize: 13, valign: "top" });
  });
  const TL = [["Feb 21, 14:16 UTC", "401,347 ETH plus staked ETH leave Bybit"], ["Feb 26", "FBI publishes 51 laundering addresses"],
    ["Mar 3", "Last payouts from FBI-listed wallets"], ["Mar 21", "Treasury delists Tornado Cash: labels change"]];
  const tlY = 3.65, tlX0 = 0.7, tlX1 = 9.3;
  T(s, "The 2025 timeline: the list arrived 5 days after the theft.", { x: 0.5, y: 3.0, w: 9, h: 0.3, fontSize: 13, bold: true });
  s.addShape(pres.shapes.LINE, { x: tlX0, y: tlY, w: tlX1 - tlX0, h: 0, line: { color: HEX.muted, width: 1.25 } });
  TL.forEach(([d, e], i) => {
    const x = tlX0 + i * (tlX1 - tlX0) / (TL.length - 1);
    s.addShape(pres.shapes.OVAL, { x: x - 0.09, y: tlY - 0.09, w: 0.18, h: 0.18, fill: { color: i === 0 ? C.accent3 : C.accent2 }, line: { type: "none" } });
    const w = 2.1, lx = Math.min(Math.max(x - w / 2, 0.5), 9.5 - w), al = i === 0 ? "left" : i === TL.length - 1 ? "right" : "center";
    T(s, d, { x: lx, y: tlY + 0.17, w, h: 0.28, fontSize: 12.5, bold: true, align: al });
    T(s, e, { x: lx, y: tlY + 0.45, w, h: 0.55, fontSize: 11.5, color: C.text2, valign: "top", align: al });
  });
}
source(s, "Sources: FBI IC3 PSA I-022625-PSA; US Treasury press release SB0057; findings F5, F15.");
notes(s, "0:45-1:05 | 20 s", "The user is a compliance analyst at an exchange. For every deposit they decide to credit, hold or report, within seconds. They need a short ranked queue and a reason for each alert. The FBI list arrived five days after the theft. The question is how much of that gap a graph closes.");

// =====================================================================================
// 4. Approach
pres.addSection({ title: "Approach" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Approach" });
title(s, "Seed from published lists, expand through history, rank with PageRank, score every live transfer");
{
  const steps = [["1  Seed", "FBI, OFAC, ScamSniffer and incident wallets, each checked on-chain", "BigQuery, GCS"],
    ["2  Expand", "Hops 1-3 forward in time over 90 days; hubs and contracts stop the walk", "Spark on Dataproc"],
    ["3  Rank", "Personalized PageRank, weighted by ETH sent, gives a risk score", "Neo4j Aura"],
    ["4  Score live", "Each new transfer joins the watchlist; pass-through rule for unlisted wallets", "Spark Streaming, Kafka"],
    ["5  Explain", "A local model reads stored facts and writes a checked reason", "Ollama, MongoDB MCP"]];
  steps.forEach(([h, b, tool], i) => {
    const x = 0.5 + i * 1.84, y = 1.3;
    card(s, x, y, 1.66, 2.55, `step ${h}`, HEX.tint);
    T(s, h, { x: x + 0.12, y: y + 0.12, w: 1.42, h: 0.35, fontSize: 14, bold: true });
    T(s, b, { x: x + 0.12, y: y + 0.52, w: 1.42, h: 1.45, fontSize: 12, color: C.text2, valign: "top" });
    T(s, tool, { x: x + 0.12, y: y + 2.0, w: 1.42, h: 0.45, fontSize: 11, bold: true, color: C.accent2, valign: "bottom" });
    if (i < steps.length - 1) arrow(s, x + 1.67, y + 1.27, x + 1.83, y + 1.27);
  });
}
T(s, paras([{ t: "Baseline in every result: exact match against the published lists.", bold: true },
  { t: "Tuned on Bybit (Feb 21, 2025). Held out: the 51 FBI wallets and the Phemex hack (Jan 23, 2025)." }]),
  { x: 0.5, y: 4.1, w: 9.0, h: 0.75, fontSize: 13, valign: "top", paraSpaceAfter: 4 });
notes(s, "1:05-1:30 | 25 s", "The approach has five steps. Seed from published lists: FBI, OFAC, ScamSniffer and incident wallets. Expand through 90 days of history in Spark, up to three hops, forward in time, stopping at hubs and contracts. Rank wallets with personalized PageRank in Neo4j. Score every live transfer against the watchlist in Spark Streaming. A local language model explains each alert from stored facts. The baseline everywhere is exact list matching.");

// =====================================================================================
// 5. Data sources
pres.addSection({ title: "Data" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
title(s, "Seven sources give {bronze_rows} transfers of history and a live feed of 7,200 blocks a day");
table(s, [
  ["Source", "Size", "Dates", "Main fields", "Why it matters"],
  ["BigQuery crypto_ethereum: traces + token_transfers", "{bronze_rows} transfers, {bronze_edges_gb} GB", "Jan 1 - Apr 1, 2025", "from, to, value, ts, block, tx hash, trace address / log index, token", "All ETH and 8-token flows; the 401,347 ETH theft is a trace"],
  ["BigQuery crypto_ethereum: contracts", "{contracts_rows} addresses", "2015 - Apr 1, 2025", "address, block_timestamp", "Contracts end the hop walk"],
  ["FBI IC3 PSA I-022625-PSA", "51 addresses", "published Feb 26, 2025", "address", "Answer key for backtest A"],
  ["OFAC SDN list (0xB10C mirror)", "123 current, 215 ever listed", "history to Nov 2026", "address, listed and delisted dates", "Sanctions screening with effective dates"],
  ["ScamSniffer scam database", "{scamsniffer_dec} addresses", "pulled Dec 2026", "address", "Live list hits"],
  ["Incident reports + explorer labels", "{incident_seeds} seeds, {exits_n} exits", "Jan-Feb 2025 incidents", "address, role, category, source URL", "Phemex held-out test; named exits"],
  ["Binance ETHUSDT daily close", "{prices_days} days", "Jan 1 - Apr 1, 2025 + last 30 days", "date, symbol, usd", "USD and ETH-equivalent amounts"],
  ["Alchemy live blocks", "7,200 blocks, ~1.26M tx a day", "live since cloud start", "block, tx hash, from, to, value, token logs", "Scores new deposits in seconds"],
], { x: 0.5, y: 1.12, w: 9.0, colW: [2.0, 1.55, 1.45, 2.05, 1.95], fontSize: 9.5, rowH: 0.4 });
source(s, "Bronze: {bronze_gb} GB of Parquet on GCS. BigQuery billed {bq_gb_billed_dec} GB in December. Rights and hard parts: docs/data_sources.md.");
notes(s, "1:30-2:00 | 30 s", "Seven sources feed the pipeline. BigQuery's public Ethereum dataset gives traces, token transfers and contracts for January through March 2025: {bronze_rows} transfers in {bronze_edges_gb} GB of Parquet. Traces matter because the Bybit theft itself was an internal transfer. The FBI, OFAC and ScamSniffer lists and the incident reports give the seeds and the held-out answer key. Binance daily closes convert amounts to USD. Alchemy streams about 7,200 new blocks a day. Rights and hard parts for each source are in docs/data_sources.md.");

// =====================================================================================
// 6. Architecture
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
title(s, "Ten tools run the pipeline, each with one job");
if (fs.existsSync(ARCH_PNG)) {
  s.addImage({ path: ARCH_PNG, x: 0.85, y: 1.08, w: 8.3, h: 8.3 * 520 / 1000,
    altText: "Architecture: BigQuery exports to Cloud Storage bronze; Spark on Dataproc builds silver and gold; gold loads Neo4j Aura, MongoDB Atlas and DuckDB. Alchemy feeds a listener VM, Redpanda and Spark Structured Streaming, which writes alerts to Atlas and a GCS archive. Ollama reads Atlas over the MongoDB MCP server. Streamlit on Cloud Run serves the dashboard." });
} else pending(s, 0.85, 1.1, 8.3, 4.0, "docs/architecture.png missing: run node slides/build/make_architecture.js --png");
notes(s, "2:00-2:40 | 40 s", "Left to right: sources, the bronze, silver and gold layers, then serving. BigQuery scans history once and exports Parquet to Cloud Storage. Spark on Dataproc cleans it into silver and builds the gold hop edges, features and watchlist. Gold loads into Neo4j Aura for PageRank and paths, into MongoDB Atlas for serving, and as Parquet for DuckDB. The bottom lane is live. Alchemy feeds a listener on a VM, which writes to Redpanda. Spark Structured Streaming scores each transfer and writes alerts to Atlas and to an archive on GCS. Ollama runs {ai_model} locally and reads Atlas through the read-only MongoDB MCP server. Streamlit on Cloud Run shows the results.");

// =====================================================================================
// 7. Layers and data model
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
title(s, "Bronze keeps raw rows, silver cleans them, gold holds the scored graph");
{
  const L = [["Bronze", "F5E8DB", "8A5A2B", "Raw rows as pulled, append-only", ["bronze/eth_value_edges/month=", "contracts/ labels/ prices/", "stream_archive/, Kafka topics"]],
    ["Silver", "EDF0F4", "4A5A6E", "Dedupe, add USD, tag contracts", ["silver/transfers/block_date=", "addresses/ labels/", "prices_daily/"]],
    ["Gold", "FBF2D9", "8A6100", "Hop edges, features, watchlist", ["gold/hop_edges/ wallet_features/", "watchlist/ alerts/ backtest/", "Neo4j Aura, Atlas aml.*"]]];
  L.forEach(([h, fill, ink, job, where], i) => {
    const x = 0.5 + i * 3.08;
    card(s, x, 1.15, 2.92, 1.3, `layer ${h}`, fill);
    T(s, h, { x: x + 0.15, y: 1.22, w: 2.62, h: 0.3, fontSize: 15, bold: true, color: ink });
    T(s, job, { x: x + 0.15, y: 1.52, w: 2.62, h: 0.4, fontSize: 11.5, bold: true, valign: "top" });
    T(s, where.map((l, j) => ({ text: l, options: j < where.length - 1 ? { breakLine: true } : {} })), { x: x + 0.15, y: 1.9, w: 2.7, h: 0.5, fontSize: 9, color: C.text2, valign: "top", fontFace: "Consolas" });
  });
}
table(s, [
  ["Object", "Layer / store", "Grain", "Key"],
  ["transfers", "silver (GCS)", "one value transfer", "edge_id = tx_hash + trace_address or log_index"],
  ["addresses", "silver (GCS)", "one address in the window", "address"],
  ["labels", "silver (GCS)", "one address per source", "(address, source), effective dates"],
  ["hop_edges", "gold (GCS)", "one transfer kept in an expansion", "(edge_id, incident_id)"],
  ["wallet_features / watchlist", "gold (GCS)", "one wallet per incident / one wallet", "(address, incident_id) / address"],
  ["(:Wallet)-[:SENT]->(:Wallet)", "gold (Neo4j)", "one (from, to, incident) pair", "Wallet.address unique"],
  ["aml.alerts", "gold (Atlas)", "one alert", "(tx_hash, address, alert_type) unique"],
  ["aml.explanations", "gold (Atlas)", "one model explanation", "_id = alert key"],
], { x: 0.5, y: 2.6, w: 9.0, colW: [2.2, 1.35, 2.45, 3.0], fontSize: 9.5, rowH: 0.25 });
source(s, "All stores join on the wallet address. Full field lists: docs/data_model.md.");
notes(s, "2:40-3:10 | 30 s", "Bronze keeps raw rows exactly as extracted, partitioned by month. Silver dedupes on edge ID, drops dust, adds USD and tags contracts. Gold holds the analysis: hop edges per incident, wallet features, the watchlist and the alerts. The table gives the grain and key of each object. Every store joins on the wallet address. The transfer key is the transaction hash plus the trace or log position, so each transfer appears exactly once.");

// =====================================================================================
// 8. EDA: shape and quality
pres.addSection({ title: "Analysis" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Analysis" });
title(s, "73% of senders pay one receiver and 64% of token transfers use unknown tokens, so we follow 8 assets and stop at hubs");
stat(s, 0.5, 1.15, "{out_deg1_pct}%", "of {pop_senders} senders pay exactly one receiver; {hubs_1000} hubs have 1,000+ senders, up to {max_in_degree}", { w: 2.7, lh: 0.75 });
stat(s, 0.5, 2.65, "{nonwhitelist_token_pct}%", "of {pop_token_transfers_18d} token transfers use one of {nonwhitelist_tokens} unknown tokens", { w: 2.7, lh: 0.75 });
table(s, [
  ["Issue", "Measured", "Handling"],
  ["Zero-value transactions", "{zero_value_pct}% of {pop_tx_18d}", "Keep value-bearing transfers"],
  ["Failed transactions", "{failed_pct}%", "Keep status = 1"],
  ["Dust and poisoning spam", "{dust_pct}% move < 1e-9 ETH", "Drop in silver"],
  ["Spam tokens fake transfers", "{nonwhitelist_tokens} unknown tokens", "Follow ETH + 8 assets"],
  ["Theft sits in internal calls", "401,347 ETH only in traces", "Read traces"],
  ["Hubs and mixing contracts", "hop 2 carried {hop2_unpruned_eth_eq} ETH-eq", "Stop at > 500 receivers and at contracts"],
], { x: 3.5, y: 1.2, w: 6.0, colW: [2.0, 1.85, 2.15], fontSize: 10.5, rowH: 0.42 });
source(s, "Population EDA: all Ethereum, Feb 21 - Mar 10, 2025 (findings F6, F9, F11-F13). 90-day rerun on bronze: {pop_tx_90d} transactions.");
notes(s, "3:10-3:30 | 20 s", "The data has two traps. {out_deg1_pct}% of senders pay exactly one receiver, and a few hubs reach up to {max_in_degree} counterparties. {nonwhitelist_token_pct}% of token transfers use one of {nonwhitelist_tokens} unknown tokens, many of them spam. So the pipeline follows ETH plus 8 real assets, and it stops at hubs and contracts.");

// =====================================================================================
// 9. EDA: timing
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Analysis" });
title(s, "Bybit funds reached 79 wallets in 24 hours and 5,266 in 7 days, so the watchlist refreshes during an incident");
{
  const rows = readCsv("fanout_first_arrival.csv");
  if (rows) {
    const days = 18, step = 0.5, labels = [], h1 = [], h2 = [];
    const hrs = rows.map((r) => ({ hop: r.hop, h: parseFloat(r.hours_since_hack) }));
    for (let d = 0; d <= days + 1e-9; d += step) {
      labels.push(Number.isInteger(d) ? String(d) : "");
      h1.push(hrs.filter((r) => r.hop === "1" && r.h <= d * 24).length);
      h2.push(hrs.filter((r) => r.hop === "2" && r.h <= d * 24).length);
    }
    s.addChart(pres.charts.LINE, [{ name: "Hop 1", labels, values: h1 }, { name: "Hop 2", labels, values: h2 }], Object.assign(chartBase(), {
      x: 0.4, y: 1.15, w: 5.9, h: 3.8, title: "Bybit-lineage wallets reached (cumulative)",
      chartColors: [HEX.gold, HEX.tealData], lineSize: 2, lineDataSymbol: "none",
      showLegend: true, legendPos: "t", legendFontFace: "+mn-lt", legendFontSize: 11, legendColor: HEX.slate,
      valAxisLabelFormatCode: "#,##0", catAxisTitle: "Days since the exploit", showCatAxisTitle: true,
    }));
    T(s, `Hop 2: ${h2[h2.length - 1].toLocaleString("en-US")}`, { x: 4.85, y: 1.95, w: 1.35, h: 0.25, fontSize: 11, bold: true });
    T(s, `Hop 1: ${h1[h1.length - 1].toLocaleString("en-US")}`, { x: 4.85, y: 3.0, w: 1.35, h: 0.25, fontSize: 11, bold: true });
  } else pending(s, 0.4, 1.15, 5.9, 3.8, "data/eda/fanout_first_arrival.csv missing");
  const ms = readCsv("fanout_milestones.csv");
  const lab = { 1: "1 hour", 6: "6 hours", 24: "24 hours", 72: "3 days", 168: "7 days", 432: "18 days" };
  if (ms) table(s, [["Within", "Wallets reached"], ...ms.map((r) => [lab[r.within_hours] || r.within_hours + " h", Number(r.wallets_reached).toLocaleString("en-US")])],
    { x: 6.6, y: 1.25, w: 2.9, colW: [1.3, 1.6], fontSize: 11, rowH: 0.3 });
  T(s, "The 51 FBI wallets paid out on 11 straight days, Feb 21 - Mar 3. A one-time snapshot at 24 hours holds 1.1% of the spread.",
    { x: 6.6, y: 3.55, w: 2.9, h: 1.3, fontSize: 12.5, valign: "top" });
}
source(s, "Time-respecting, hub- and contract-pruned expansion from the 52 Bybit seeds (findings F15).");
notes(s, "3:30-3:50 | 20 s", "Timing shapes the design. Bybit funds reached {reach_24h} wallets in the first 24 hours, {reach_72h} in 3 days and {reach_7d} in 7 days. The FBI-listed wallets released funds steadily for 11 days. A one-time snapshot misses most of the spread, so the watchlist refreshes during an incident.");

// =====================================================================================
// 10. EDA: signature
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Analysis" });
title(s, "{q4_hop1_pct}% of Bybit hop-1 wallets pass funds on within 30 minutes, {sig_lift}x the rate of all wallets, so the signal works with the graph");
{
  // Dwell bins: chart_data.json holds them at full time precision (findings F16). The CSV fallback
  // rounds dwell to 0.01 h, which shifts the first two bins.
  let labels = null, n = null;
  const cd = path.join(__dirname, "chart_data.json");
  if (fs.existsSync(cd)) { const d = JSON.parse(fs.readFileSync(cd, "utf8")).dwell; if (d) { labels = d.labels; n = d.n; } }
  const rows = labels ? null : readCsv("dwell_hop1_eoa.csv");
  if (rows) {
    const eoa = rows.filter((r) => r.is_contract === "False").map((r) => parseFloat(r.dwell_hours) * 60);
    const bins = [["<1 min", 0, 1], ["1-2", 1, 2], ["2-5", 2, 5], ["5-10", 5, 10], ["10-30", 10, 30], ["30-60", 30, 60], ["1-3 h", 60, 180], [">3 h", 180, 1e12]];
    labels = bins.map((b) => b[0]); n = bins.map(([, lo, hi]) => eoa.filter((m) => m >= lo && m < hi).length);
  }
  if (n) {
    const tot = n.reduce((a, b) => a + b, 0);
    s.addChart(pres.charts.BAR, [{ name: "Hop-1 wallets", labels, values: n }], Object.assign(chartBase(), {
      x: 0.4, y: 1.15, w: 5.0, h: 3.8, barDir: "col", title: `Minutes to first onward transfer (n = ${tot.toLocaleString("en-US")})`,
      chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 35, showValue: true, dataLabelPosition: "outEnd",
      valAxisHidden: true, valGridLine: { style: "none" },
    }));
  } else pending(s, 0.4, 1.15, 5.0, 3.8, "dwell data missing: slides/build/chart_data.json or data/eda/dwell_hop1_eoa.csv");
  if (has("pop_sig_pct")) {
    s.addChart(pres.charts.BAR, [{ name: "Share with the signature (%)", labels: ["Bybit hop-1 wallets", "All wallets >= 1 ETH, Q1 2025"],
      values: [N.q4_hop1_pct, N.pop_sig_pct] }], Object.assign(chartBase(), {
      x: 5.6, y: 1.15, w: 3.9, h: 2.6, barDir: "col", title: "Dwell <= 30 min and out/in 0.95-1.05 (%)",
      chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 60, showValue: true, dataLabelPosition: "outEnd",
      dataLabelFormatCode: "0.0", valAxisHidden: true, valGridLine: { style: "none" },
    }));
  } else pending(s, 5.6, 1.15, 3.9, 2.6, "Population base rate pending: Q4 gives {pop_sig_pct}% of all wallets against {hop1_sig_pct}% of Bybit hop-1 wallets");
  T(s, paras([
    { t: "Median hold: {dwell_median_min} min; 90th percentile: {dwell_p90_min} min.", bullet: true },
    { t: "{hop1_sig_pct}% forward 95-105% of what they received.", bullet: true },
    { t: "Lift over all wallets: {sig_lift}x. The stream fires PASS_THROUGH only on wallets paid by a watchlist wallet.", bullet: true },
  ]), { x: 5.6, y: 3.85, w: 3.9, h: 1.15, fontSize: 12, valign: "top", paraSpaceAfter: 3 });
}
source(s, "{hop1_eoas} hop-1 user wallets (EOAs) that received Bybit funds from a seed (findings F16); population from query Q4.");
notes(s, "3:50-4:15 | 25 s", "This is the behavioural signal. Of {hop1_eoas} hop-1 wallets, the median holds funds for {dwell_median_min} minutes. {hop1_sig_pct}% forward between 95 and 105% of what they received. Across {pop_wallets} wallets holding at least 1 ETH in the first quarter of 2025, {pop_sig_pct}% show the same pattern, so the lift is {sig_lift} times. The pattern is common in normal traffic. The stream uses it together with the graph: it fires only when an unlisted wallet received from a watchlist wallet.");

// =====================================================================================
// 11. Queries and checks
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Analysis" });
title(s, "Five methods return the same 7,161 wallets within two hops of the Bybit seeds");
{
  const cx = 2.3, cy = 3.1, rad = 1.3;
  s.addShape(pres.shapes.OVAL, { x: cx - 0.7, y: cy - 0.5, w: 1.4, h: 1.0, fill: { color: C.text1 }, line: { type: "none" }, objectName: "center count" });
  T(s, "{wallets_2hop}", { x: cx - 0.7, y: cy - 0.32, w: 1.4, h: 0.4, fontSize: 20, bold: true, color: C.background1, align: "center", fontFace: "Arial" });
  T(s, "2,372 + 4,789", { x: cx - 0.7, y: cy + 0.08, w: 1.4, h: 0.25, fontSize: 10, color: C.accent5, align: "center" });
  const M = [["BigQuery SQL", "{wallets_2hop}"], ["DuckDB walk", "{wallets_2hop}"], ["Spark SQL", "{q3_count}"], ["Neo4j Cypher", "{q5_count}"], ["Atlas $graphLookup", "{q10_count}"]];
  M.forEach(([h, v], i) => {
    const a = -Math.PI / 2 + i * 2 * Math.PI / 5, x = cx + rad * Math.cos(a) * 1.05, y = cy + rad * Math.sin(a);
    s.addShape(pres.shapes.LINE, { x: Math.min(cx, x), y: Math.min(cy, y), w: Math.abs(x - cx) || 0.001, h: Math.abs(y - cy) || 0.001,
      flipH: x < cx, flipV: y < cy, line: { color: C.accent5, width: 1 } });
  });
  M.forEach(([h, v], i) => {
    const a = -Math.PI / 2 + i * 2 * Math.PI / 5, x = cx + rad * Math.cos(a) * 1.05, y = cy + rad * Math.sin(a);
    s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: x - 0.72, y: y - 0.28, w: 1.44, h: 0.56, fill: { color: HEX.tint }, line: { color: HEX.teal, width: 1 }, rectRadius: 0.06 });
    T(s, h, { x: x - 0.7, y: y - 0.26, w: 1.4, h: 0.25, fontSize: 10, bold: true, color: C.accent2, align: "center" });
    T(s, v, { x: x - 0.7, y: y - 0.01, w: 1.4, h: 0.27, fontSize: isPending(v) ? 11 : 13, bold: true, align: "center" });
  });
  table(s, [["#", "Store", "Question", "Cost / runtime"],
    ...N.queries.map(([q, , store, qq, ck]) => [q, store, qq, `{${ck}}`])],
    { x: 4.45, y: 1.15, w: 5.05, colW: [0.42, 0.92, 2.61, 1.1], fontSize: 9, rowH: 0.33 });
}
source(s, "Each query file in queries/ has a header (question, store, check, cost) and a saved result in queries/results/.");
notes(s, "4:15-4:50 | 35 s", "Every key number is checked. The 2-hop count is computed five ways. BigQuery staged joins and a DuckDB path walk both give {wallets_2hop}. Spark SQL on the re-extracted bronze gives {q3_count}, which shows the 90-day export is complete for the window. Cypher in Neo4j gives {q5_count}. MQL graphLookup in Atlas gives {q10_count}. The table lists the ten queries. Each file has a header with its question, its check and its cost or runtime, and its result is saved under queries/results.");

// =====================================================================================
// 12. Result: backtest A
pres.addSection({ title: "Results" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Results" });
title(s, "Seeded with the exploiter alone, the graph flagged {fbi_hop1} of 51 FBI wallets {lead_days} days early");
if (has("fbi_hop1") && has("fbi_hop2") && has("fbi_hop3")) {
  s.addChart(pres.charts.BAR, [{ name: "FBI wallets flagged before Feb 26", labels: ["Hop 1", "Hop <= 2", "Hop <= 3", "List only"],
    values: [N.fbi_hop1, N.fbi_hop2, N.fbi_hop3, 0] }], Object.assign(chartBase(), {
    x: 0.4, y: 1.15, w: 5.4, h: 3.8, barDir: "col", title: "FBI wallets flagged before the PSA (of 51)",
    chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 50, showValue: true, dataLabelPosition: "outEnd",
    valAxisHidden: true, valGridLine: { style: "none" }, valAxisMaxVal: 58, valAxisMinVal: 0,
  }));
} else pending(s, 0.4, 1.15, 5.4, 3.8, "Backtest A pending (Q9): FBI wallets flagged before Feb 26 at hop 1 / 2 / 3 = {fbi_hop1} / {fbi_hop2} / {fbi_hop3}; list-only = 0");
stat(s, 6.1, 1.15, "{exploiter_to_fbi_wallets} of 51", "FBI wallets received funds straight from the exploiter on Feb 21", { w: 3.4 });
stat(s, 6.1, 2.35, "{lead_days} days", "median lead time: PSA time minus first-flag time", { w: 3.4 });
stat(s, 6.1, 3.55, "0", "wallets flagged by list-only screening before Feb 26", { w: 3.4 });
source(s, "Seed: exploiter 0x4766...86e2, known {exploit_ts}. Held-out positives: 51 FBI addresses, PSA {fbi_psa_date}. Query Q9.");
notes(s, "4:50-5:25 | 35 s", "Backtest A. I seeded the graph with the exploiter address alone, known at 14:16 UTC on February 21. The 51 FBI addresses, published February 26, are the held-out answer key. {exploiter_to_fbi_wallets} of the 51 received funds straight from the exploiter on day zero. At hop 1 the graph flagged {fbi_hop1} of 51. Within three hops it flagged {fbi_hop3}. The median lead time over the FBI list is {lead_days} days. List-only screening flags nothing before February 26.");

// =====================================================================================
// 13. Result: held-out B and queue
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Results" });
title(s, "Frozen settings found all {phemex_n} Phemex laundering wallets in {phemex_lead_h} hours, and the top {queue_day} by taint hold all 51 FBI wallets");
stat(s, 0.5, 1.15, "{phemex_recall}%", "of {phemex_n} labelled Phemex wallets recovered (hack Jan 23, 2025)", { w: 2.9 });
stat(s, 0.5, 2.35, "{phemex_lead_h} h", "median lead over the published Phemex addresses", { w: 2.9 });
stat(s, 0.5, 3.55, "{queue_cut_x}x", "fewer wallets to review than flagging everyone downstream", { w: 2.9 });
if (has("queue_day") && has("naive_day")) {
  s.addChart(pres.charts.BAR, [{ name: "Wallets flagged per day", labels: ["Graph, top by taint", "Flag all downstream"],
    values: [N.queue_day, N.naive_day] }], Object.assign(chartBase(), {
    x: 3.6, y: 1.15, w: 3.2, h: 3.8, barDir: "col", title: "Wallets to review before Feb 26",
    chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 60, showValue: true, dataLabelPosition: "outEnd",
    dataLabelFormatCode: "#,##0", valAxisHidden: true, valGridLine: { style: "none" },
  }));
} else pending(s, 3.6, 1.15, 3.2, 3.8, "Queue pending: top {queue_day} by taint against {naive_day} for flag-all-downstream");
table(s, [["FBI wallets in top k by taint", "Of 51"], ["Top 51", "{fbi_top51}"], ["Top 100", "{fbi_top100}"], ["Top 500", "{fbi_top500}"]],
  { x: 7.05, y: 1.25, w: 2.45, colW: [1.35, 1.1], fontSize: 11, rowH: 0.34 });
T(s, "Frozen from Bybit: hub = 500 receivers, contracts terminal, 3 hops, taint ranking.", { x: 7.05, y: 3.0, w: 2.45, h: 1.2, fontSize: 12, color: C.text2, valign: "top" });
source(s, "Backtest B and queue: query Q9 over gold/watchlist and gold/backtest.");
notes(s, "5:25-5:45 | 20 s", "Backtest B checks that the settings transfer. With the hub threshold and the contract rule frozen from Bybit, the graph found all {phemex_n} published Phemex laundering wallets at hop 1, a median {phemex_lead_h} hours ahead. Back on Bybit, ranking reached wallets by taint keeps the review list short: the top {fbi_top51_k} hold {fbi_top51} of the 51 FBI wallets, and the top {queue_day} hold all 51. Flagging everyone downstream would put {naive_day} wallets in front of an analyst before February 26. That is {queue_cut_x} times more work.");

// =====================================================================================
// 14. Result: live and AI
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Results" });
title(s, "Live transfers score in {p50_s} s, and the local model's explanations cite {ai_wrong} wrong numbers in {ai_n}");
card(s, 0.5, 1.15, 4.35, 3.75, "live card");
card(s, 5.15, 1.15, 4.35, 3.75, "ai card");
T(s, "Live path on Google Cloud", { x: 0.7, y: 1.27, w: 4.0, h: 0.3, fontSize: 14, bold: true, color: C.accent2 });
stat(s, 0.7, 1.6, "{p50_s} s", "p50 Kafka to Atlas; p95 {p95_s} s", { w: 1.95, size: 24, bh: 0.5 });
stat(s, 2.75, 1.6, "{uptime_h} h", "uptime on Dataproc", { w: 1.95, size: 24, bh: 0.5 });
T(s, paras([
  { t: "{live_blocks} blocks and {live_edges} transfers processed live.", bullet: true },
  { t: "Replay throughput: {replay_eps} transfers/s on 12 vCPU.", bullet: true },
  { t: "Ask it twice: {alerts_atlas} alerts in Atlas, {alerts_gcs} in the GCS archive.", bullet: true },
  { t: "Local test (Nov): p50 {local_p50_s} s, counts exact in 3 of 3 runs.", bullet: true },
]), { x: 0.7, y: 2.85, w: 4.0, h: 1.95, fontSize: 11.5, valign: "top", paraSpaceAfter: 3 });
T(s, "Explanations: {ai_model} in Ollama", { x: 5.35, y: 1.27, w: 4.0, h: 0.3, fontSize: 14, bold: true, color: C.accent2 });
stat(s, 5.35, 1.6, "{ai_clean_pct}%", "of {ai_n} explanations have zero factual errors", { w: 1.95, size: 24, bh: 0.5 });
stat(s, 7.4, 1.6, "{ai_cited}", "numbers cited, {ai_wrong} not in the facts", { w: 1.95, size: 24, bh: 0.5 });
T(s, paras([
  { t: "Reads Atlas through the MongoDB MCP server, read-only user.", bullet: true },
  { t: "Every path edge, hop count and amount is checked against Neo4j and gold.", bullet: true },
  { t: "Code reads the facts in 3 MCP calls; the model writes the narrative in {ai_sec} s.", bullet: true },
  { t: "Live Q&A through MCP: the model writes a count query that returns {ai_mql} wallets at risk >= 0.9, the same number as gold.", bullet: true },
]), { x: 5.35, y: 2.85, w: 4.0, h: 1.95, fontSize: 11.5, valign: "top", paraSpaceAfter: 3 });
source(s, "Stream: src/streaming/, query Q8. AI: src/ai/, skills/aml-alert-triage, docs/ai_validation.md.");
notes(s, "5:45-6:10 | 25 s", "The live path runs in the cloud. Latency from Kafka to Atlas is {p50_s} seconds at the median and {p95_s} at p95, over {uptime_h} hours and {live_blocks} blocks. Alert counts in Atlas and in the GCS archive match: {alerts_atlas} and {alerts_gcs}. For explanations, {ai_model} runs locally in Ollama and reads Atlas through the read-only MongoDB MCP server. Of {ai_n} explanations, {ai_clean_pct}% have zero factual errors.");

// =====================================================================================
// 15. Conclusions
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Results" });
title(s, "Recommendation: refresh the graph watchlist every hour during an incident and send the top {queue_day} wallets by taint to analysts");
table(s, [
  ["#", "Conclusion", "Measured"],
  ["C1", "Graph scoring finds laundering wallets before the list", "{fbi_hop1} of 51 FBI wallets, {lead_days} days early"],
  ["C2", "Frozen settings work on a second incident", "{phemex_n} of {phemex_n} Phemex wallets, {phemex_lead_h} h early"],
  ["C3", "The analyst queue stays small", "Top {queue_day} hold all 51; {queue_cut_x}x fewer to review"],
  ["C4", "The pass-through signature adds signal on top of the graph", "{q4_hop1_pct}% against {pop_sig_pct}%, lift {sig_lift}x"],
  ["C5", "Live scoring runs in seconds in the cloud", "p50 {p50_s} s, {uptime_h} h uptime"],
  ["Base", "List-only screening", "0 of {wallets_2hop} downstream wallets"],
], { x: 0.5, y: 1.15, w: 9.0, colW: [0.6, 4.6, 3.8], fontSize: 12, rowH: 0.42 });
card(s, 0.5, 4.2, 9.0, 0.7, "recommendation", HEX.tint);
T(s, "Next: add exchange and bridge exit labels, follow swaps through DEX contracts, and test on more incidents.",
  { x: 0.7, y: 4.25, w: 8.6, h: 0.6, fontSize: 13, valign: "middle" });
notes(s, "6:10-6:30 | 20 s", "My recommendation: during an incident, refresh the graph watchlist every hour and send the top {queue_day} wallets by taint to analysts, with the model's explanation attached. That flags laundering wallets days before the list, keeps the queue small, and scores deposits in seconds. Next steps are exit labels, swap tracing and more incidents. Now the demo.");

// =====================================================================================
// 16. Demo and repo
pres.addSection({ title: "Demo" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Demo" });
title(s, "The demo shows each layer running, and one command rebuilds it from the repo");
{
  const D = [["6:30", "GCP console: Dataproc jobs, VM ftm-kafka, GCS layer folders"],
    ["7:00", "Streamlit on Cloud Run: start the Bybit day-0 replay, watch alerts arrive"],
    ["8:00", "Neo4j Browser: exploiter to FBI wallet to THORChain router; PageRank top 10"],
    ["8:45", "Atlas: Q6 window counts, Q7 search, $graphLookup = {wallets_2hop}"],
    ["9:15", "Ollama analyst over MongoDB MCP: why was 0x36ed...94cb flagged?"],
    ["10:15", "Repo walkthrough"]];
  T(s, "Demo order", { x: 0.5, y: 1.15, w: 4.5, h: 0.3, fontSize: 14, bold: true, color: C.accent2 });
  D.forEach(([t, d], i) => {
    const y = 1.55 + i * 0.52;
    T(s, t, { x: 0.5, y, w: 0.65, h: 0.45, fontSize: 12, bold: true, valign: "top" });
    T(s, d, { x: 1.2, y, w: 3.8, h: 0.48, fontSize: 12, color: C.text2, valign: "top" });
  });
  card(s, 5.3, 1.15, 4.2, 3.75, "repo map");
  T(s, "Repo map", { x: 5.5, y: 1.25, w: 3.8, h: 0.3, fontSize: 14, bold: true, color: C.accent2 });
  const tree = ["README.md        run, results, demo link", "infra/run_all.sh one command, steps 00-90",
    "src/bronze/      BigQuery export, labels", "src/silver/      clean and conform", "src/gold/        hops, features, watchlist",
    "src/graph/       Neo4j load, PageRank", "src/streaming/   listener, Spark SS", "src/serve/       Atlas, Streamlit",
    "src/ai/          Ollama + MCP, validate", "queries/         Q1-Q10 + results/", "skills/          agent skills, MCP config",
    "docs/            architecture, data model"];
  T(s, tree.map((l, i) => ({ text: l, options: i < tree.length - 1 ? { breakLine: true } : {} })),
    { x: 5.5, y: 1.62, w: 3.9, h: 3.2, fontSize: 10.5, fontFace: "Consolas", valign: "top", paraSpaceAfter: 2 });
}
source(s, "Run: cp .env.example .env  then  bash infra/run_all.sh.  Repo: {repo_url}.  Recording: {recording_url}");
notes(s, "6:30-11:30 | 5 min, full script in docs/recording_script.md", "6:30 GCP console: Dataproc jobs list, the batch jobs succeeded and the streaming job has run {uptime_h} hours; the ftm-kafka VM; the bronze, silver and gold folders in the bucket. 7:00 Streamlit on Cloud Run: live counters and latency; run infra/replay_bybit.sh and watch GRAPH_HIT and PASS_THROUGH alerts arrive. 8:00 Neo4j Browser: the path from the exploiter to an FBI wallet to the THORChain router, then the PageRank top 10. 8:45 Atlas: the Q6 window counts, the Q7 search for THORChain, and graphLookup returning {wallets_2hop}. 9:15 The Ollama analyst over the MongoDB MCP server: ask why 0x36ed...94cb was flagged, then show the validation table. 10:15 Repo walkthrough: README and the one-command run, infra, src by layer, queries with results, skills, docs, and docs/agent_instructions.md for how the agents were controlled.");

// ---------- write ----------
(async () => {
  await pres.writeFile({ fileName: OUT });
  await applyTheme(OUT, THEME);
  console.log("wrote", OUT);
  const m = [...missing].sort();
  console.log(m.length ? `${m.length} placeholders still null in final_numbers.json:\n  ${m.join(", ")}` : "all numbers filled");
})();
