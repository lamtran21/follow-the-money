// Progress-update deck (lean: one question or one point per slide, with its evidence).
// Run from slides/build:  node build_deck.js
const path = require("path");
const fs = require("fs");
const pptxgen = require("pptxgenjs");
const { applyTheme } = require("./apply_theme.js");

const D = JSON.parse(fs.readFileSync(path.join(__dirname, "chart_data.json"), "utf8"));
const FIG = path.join(__dirname, "..", "..", "figures");
const OUT = path.join(__dirname, "..", "Progress_Update.pptx");

// Theme = proposal deck theme (navy / gold / teal / red, Arial + Calibri)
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
  tealData: "00869C", red: "C2412D", muted: "5B6B80", grid: "E3E8EE", white: "FFFFFF" };

const pres = new pptxgen();
pres.layout = "LAYOUT_16x9"; // 10 x 5.625 in
pres.theme = { headFontFace: THEME.headFontFace, bodyFontFace: THEME.bodyFontFace };
pres.title = "Follow the Money: Progress Update";
pres.author = "Lam Tran";
const C = pres.SchemeColor;

// ---------- layouts ----------
pres.defineSlideMaster({
  title: "TITLE_DARK",
  background: { color: C.text1 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.55, y: 1.25, w: 5.6, h: 1.9, fontFace: "Arial",
        fontSize: 34, bold: true, color: C.background1, valign: "bottom", align: "left", margin: 0 }, text: "" } },
    { placeholder: { options: { name: "body", type: "body", x: 0.55, y: 3.3, w: 5.8, h: 0.5, fontSize: 15,
        color: C.accent5, align: "left", margin: 0 }, text: "" } },
  ],
});
pres.defineSlideMaster({
  title: "CONTENT",
  background: { color: C.background1 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.5, y: 0.3, w: 9.0, h: 0.7, fontFace: "Arial",
        fontSize: 24, bold: true, color: C.text1, valign: "middle", align: "left", margin: 0 }, text: "" } },
    { text: { text: "Follow the Money  |  Progress update", options: { x: 0.5, y: 5.25, w: 5, h: 0.25,
        fontSize: 9, color: C.accent4, margin: 0 } } },
  ],
  slideNumber: { x: 9.05, y: 5.25, w: 0.45, h: 0.25, fontSize: 9, color: HEX.muted, align: "right" },
});

// ---------- helpers ----------
const T = (s, text, o) => s.addText(text, Object.assign({ isTextBox: true, margin: 0, fontSize: 14, color: C.text1 }, o));
const card = (s, x, y, w, h, name, fill) =>
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, fill: { color: fill || C.background2 }, line: { type: "none" },
    rectRadius: 0.08, objectName: name });
const kicker = (s, text) => T(s, text, { x: 0.5, y: 1.05, w: 9.0, h: 0.4, fontSize: 15, color: C.text2 });
const stat = (s, x, y, big, label, o = {}) => {
  T(s, big, { x, y, w: o.w || 3.2, h: 0.75, fontFace: "Arial", fontSize: o.size || 40, bold: true, color: o.color || C.text1 });
  T(s, label, { x, y: y + 0.78, w: o.w || 3.2, h: 0.7, fontSize: 13, color: C.text2, valign: "top" });
};
const source = (s, text) => T(s, text, { x: 0.5, y: 4.88, w: 9.0, h: 0.3, fontSize: 10, color: C.accent4 });
const chartBase = () => ({
  catAxisLabelColor: HEX.slate, valAxisLabelColor: HEX.slate, catAxisLabelFontFace: "+mn-lt",
  valAxisLabelFontFace: "+mn-lt", catAxisLabelFontSize: 11, valAxisLabelFontSize: 10,
  valGridLine: { color: HEX.grid, size: 0.75 }, catGridLine: { style: "none" },
  catAxisLineShow: true, valAxisLineShow: false, catAxisLineColor: HEX.grid,
  titleFontFace: "+mn-lt", titleFontSize: 12, titleColor: HEX.slate, showTitle: true,
  dataLabelFontFace: "+mn-lt", dataLabelFontSize: 10, dataLabelColor: HEX.slate,
  catAxisTitleFontFace: "+mn-lt", catAxisTitleColor: HEX.slate, catAxisTitleFontSize: 11,
});
const arrow = (s, x1, y1, x2, y2) => s.addShape(pres.shapes.LINE, {
  x: Math.min(x1, x2), y: Math.min(y1, y2), w: Math.abs(x2 - x1) || 0.001, h: Math.abs(y2 - y1) || 0.001,
  flipH: x2 < x1, flipV: y2 < y1, line: { color: HEX.muted, width: 1.25, endArrowType: "triangle" } });

// =====================================================================================
// 1. Title
pres.addSection({ title: "Why" });
let s = pres.addSlide({ masterName: "TITLE_DARK", sectionTitle: "Why" });
s.addText("Follow the Money: Progress Update", { placeholder: "title" });
s.addText("Real-time wallet risk scoring on Ethereum  |  Scalable Data Systems & AI Pipelines", { placeholder: "body" });
T(s, "Lam Tran", { x: 0.55, y: 4.15, w: 4, h: 0.35, fontSize: 18, bold: true, color: C.background1 });
T(s, "November 2026", { x: 0.55, y: 4.5, w: 4, h: 0.3, fontSize: 13, color: C.accent5 });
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
s.addNotes("Progress update. Order: the problem and why it matters, the data model, what the data looks like, what has been built and found, and what comes next.");

// =====================================================================================
// 2. The problem
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Why" });
s.addText("Problem: illicit funds arrive a few hops away", { placeholder: "title" });
kicker(s, "Exchanges screen each deposit against lists of known-bad wallets, and must decide within seconds.");
const chain = [["Listed wallet", "on FBI / OFAC list", C.accent3, "Caught"], ["Hop 1", "fresh wallet", C.accent1, "Missed"],
  ["Hop 2", "fresh wallet", C.accent2, "Missed"], ["Exchange deposit", "credit, hold or report?", C.text1, "Decision"]];
chain.forEach(([h, sub, col, verdict], i) => {
  const x = 0.75 + i * 2.25, y = 2.0;
  s.addShape(pres.shapes.OVAL, { x: x + 0.45, y, w: 0.85, h: 0.85, fill: { color: col }, line: { type: "none" }, objectName: `chain ${h}` });
  T(s, h, { x: x - 0.2, y: y + 1.0, w: 2.15, h: 0.32, fontSize: 15, bold: true, align: "center" });
  T(s, sub, { x: x - 0.2, y: y + 1.32, w: 2.15, h: 0.3, fontSize: 12, color: C.text2, align: "center" });
  T(s, verdict, { x: x - 0.2, y: y + 1.72, w: 2.15, h: 0.3, fontSize: 13, bold: true, align: "center",
    color: verdict === "Missed" ? C.accent3 : C.text2 });
  if (i < chain.length - 1) arrow(s, x + 1.38, y + 0.43, x + 2.62, y + 0.43);
});
T(s, "Exact-match screening misses anything one or two hops away. Flagging every counterparty freezes innocent customers.",
  { x: 0.5, y: 4.25, w: 9.0, h: 0.55, fontSize: 14, color: C.text1 });
s.addNotes("Who has the problem: AML and sanctions teams at exchanges, custodians and payment processors. Launderers move funds through fresh intermediate wallets before depositing, so a list lookup on the depositing address finds nothing.");

// =====================================================================================
// 3. Why it matters
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Why" });
s.addText("Why it matters: lists missed every downstream wallet", { placeholder: "title" });
kicker(s, "Feb 2025: DPRK hackers stole about $1.5B from Bybit; the FBI listed 51 wallets.");
stat(s, 0.5, 1.85, "52", "wallets on the lists\n(51 FBI + the exploiter)", { w: 2.8 });
stat(s, 3.55, 1.85, "7,161", "wallets the money reached\nwithin 2 hops in 10 days", { w: 2.8, color: C.accent3 });
stat(s, 6.6, 1.85, "0", "of those 7,161 are on\nany list we hold", { w: 2.8 });
card(s, 0.5, 3.75, 9.0, 0.95, "takeaway");
T(s, "Goal: score every incoming transfer by its distance and flow strength to known illicit wallets, so analysts work a short ranked queue.",
  { x: 0.75, y: 3.85, w: 8.5, h: 0.75, fontSize: 14, valign: "middle" });
source(s, "Sources: FBI IC3 PSA I-022625-PSA; our BigQuery hop expansion, Feb 21 – Mar 10 2025 (findings F10, F21).");
s.addNotes("Our own data makes the case. The lists name 52 Bybit wallets. Within two hops and ten days, the stolen funds reached 7,161 more wallets, none of which appear on the FBI, OFAC or ScamSniffer lists. Those wallets received about 628k ETH-equivalent at hop 1.");

// =====================================================================================
// 4. Data model (diagram)
pres.addSection({ title: "Data" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
s.addText("Data model: transfers and wallets, joined on address", { placeholder: "title" });
const box = (x, y, w, name, grain, rows, kind) => {
  const fill = kind === "edge" ? "E3F1F3" : "FBF1DC";
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h: 0.95, fill: { color: fill },
    line: { color: kind === "edge" ? HEX.teal : HEX.gold, width: 1 }, rectRadius: 0.06, objectName: `table ${name}` });
  T(s, name, { x: x + 0.1, y: y + 0.08, w: w - 0.2, h: 0.28, fontFace: "Consolas", fontSize: 12, bold: true });
  T(s, grain, { x: x + 0.1, y: y + 0.38, w: w - 0.2, h: 0.27, fontSize: 11, color: C.text2 });
  T(s, rows, { x: x + 0.1, y: y + 0.63, w: w - 0.2, h: 0.25, fontSize: 11, bold: true, color: C.text2 });
};
const R1 = 1.35, bw = 1.62, gx = 0.225;
const top = [["seeds", "1 row = label", "2,705 rows", "node"], ["hop1_edges", "1 row = transfer", "4,547 rows", "edge"],
  ["hop2_edges", "1 row = transfer", "13,456 rows", "edge"], ["subgraph_edges", "1 row = transfer", "12,943 rows", "edge"],
  ["watchlist", "1 row = wallet", "7,671 rows", "node"]];
const X = (i) => 0.5 + i * (bw + gx);
top.forEach(([n, g, r, k], i) => {
  box(X(i), R1, bw, n, g, r, k);
  if (i < top.length - 1) arrow(s, X(i) + bw + 0.02, R1 + 0.47, X(i + 1) - 0.02, R1 + 0.47);
});
const R2 = 3.05;
box(X(1), R2, bw, "hop1_nodes", "1 row = wallet", "2,394 rows", "node");
box(X(3), R2, bw, "contract_flags", "1 row = wallet", "10,846 rows", "node");
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: X(4), y: R2, w: bw, h: 0.95, fill: { color: C.background1 },
  line: { color: HEX.muted, width: 1, dashType: "dash" }, rectRadius: 0.06, objectName: "table alerts planned" });
T(s, "alerts", { x: X(4) + 0.1, y: R2 + 0.08, w: bw - 0.2, h: 0.28, fontFace: "Consolas", fontSize: 12, bold: true });
T(s, "1 row = live hit", { x: X(4) + 0.1, y: R2 + 0.38, w: bw - 0.2, h: 0.27, fontSize: 11, color: C.text2 });
T(s, "planned (MongoDB)", { x: X(4) + 0.1, y: R2 + 0.63, w: bw - 0.2, h: 0.25, fontSize: 11, bold: true, color: C.text2 });
arrow(s, X(1) + 0.5, R1 + 0.97, X(1) + 0.5, R2 - 0.02);             // hop1_edges -> hop1_nodes
arrow(s, X(1) + bw + 0.02, R2 + 0.3, X(2) + 0.5, R1 + 0.97);        // hop1_nodes -> hop2_edges
arrow(s, X(3) + 0.5, R2 - 0.02, X(3) + 0.5, R1 + 0.97);             // contract_flags -> subgraph_edges
arrow(s, X(4) + 0.5, R1 + 0.97, X(4) + 0.5, R2 - 0.02);             // watchlist -> alerts
T(s, "first tainted time", { x: X(2) + 0.6, y: 2.75, w: 1.2, h: 0.25, fontSize: 10, color: C.text2 });
T(s, "prune contracts", { x: X(3) + 0.6, y: 2.5, w: 1.1, h: 0.25, fontSize: 10, color: C.text2 });
T(s, "stream join", { x: X(4) + 0.6, y: 2.5, w: 1.0, h: 0.25, fontSize: 10, color: C.text2 });
T(s, "Teal = transfer grain (key: tx_hash, from, to, asset).   Gold = wallet grain (key: address).",
  { x: 0.5, y: 4.3, w: 9.0, h: 0.3, fontSize: 12, color: C.text2 });
source(s, "Built in BigQuery (dataset aml), exported to Parquet; watchlist scored locally. Address links graph, watchlist and stream.");
s.addNotes("Read left to right: seeds produce hop-1 transfers. hop1_nodes gives each receiving wallet its first tainted time, so hop 2 only follows money after it arrived. contract_flags removes contracts that mix in unrelated volume. The pruned subgraph is scored into the watchlist, which the stream joins on address to produce alerts. Known gap: the transfer key is not unique yet; trace_id / log_index will be added.");

// =====================================================================================
// 5. EDA: heavy tails
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
s.addText("EDA: a few hubs touch everyone, so we prune them", { placeholder: "title" });
stat(s, 0.5, 1.3, "73%", "of 4.6M senders paid exactly one receiver in 18 days", { w: 3.3 });
stat(s, 0.5, 2.9, "579", "addresses with 1,000+ distinct senders: token contracts, routers, exchanges", { w: 3.3 });
s.addImage({ path: path.join(FIG, "degree_ccdf.png"), x: 4.2, y: 1.15, w: 5.3, h: 3.31,
  altText: "Log-log chart: share of addresses with degree at least k, for in- and out-degree. Both fall steadily; a tail reaches 800k counterparties." });
source(s, "All Ethereum transactions, Feb 21 – Mar 10 2025 (22.6M; BigQuery, ~10 GB scanned).");
s.addNotes("Degree is heavy-tailed. Two hops through a single hub such as the USDT contract (802k distinct senders) would reach most of Ethereum. So the expansion stops at hubs (more than 500 receivers) and at contracts.");

// =====================================================================================
// 6. EDA: noise
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
s.addText("EDA: most raw activity is noise, so we filter first", { placeholder: "title" });
const noise = [["53%", "of transactions move zero ETH", "Use value-bearing transfers only"],
  ["64%", "of token transfers involve one of 48,385 junk tokens", "Follow 8 real assets only"],
  ["401k ETH", "of the theft is invisible in the transactions table", "Read internal transfers (traces)"]];
noise.forEach(([big, what, fix], i) => {
  const x = 0.5 + i * 3.08;
  card(s, x, 1.25, 2.85, 3.35, `noise ${i + 1}`);
  T(s, big, { x: x + 0.22, y: 1.45, w: 2.45, h: 0.75, fontFace: "Arial", fontSize: 34, bold: true, color: i === 1 ? C.accent3 : C.text1 });
  T(s, what, { x: x + 0.22, y: 2.25, w: 2.45, h: 0.9, fontSize: 14, color: C.text2, valign: "top" });
  T(s, "So:", { x: x + 0.22, y: 3.3, w: 2.45, h: 0.3, fontSize: 12, bold: true, color: C.accent2 });
  T(s, fix, { x: x + 0.22, y: 3.6, w: 2.45, h: 0.8, fontSize: 14, valign: "top" });
});
source(s, "Same window. Spam tokens can also forge Transfer events from any wallet, which would put junk on the trail.");
s.addNotes("Three filters came from EDA. Zero-value transactions are approvals and contract calls. Most token transfers are spam, airdropped to famous addresses within hours (the exploiter received a dozen junk tokens on day 0). And the theft itself, 401k ETH, was an internal call from Bybit's Safe wallet, so it only appears in traces.");

// =====================================================================================
// 7. What we executed
pres.addSection({ title: "Executed" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Built: the batch pipeline runs end to end", { placeholder: "title" });
kicker(s, "From public labels to a scored watchlist of 7,671 wallets, using 12% of the BigQuery free tier.");
const steps = [["Labels", "FBI, OFAC, ScamSniffer"], ["BigQuery", "2-hop expansion on traces + tokens"],
  ["Parquet", "export the subgraph"], ["DuckDB", "EDA and recount"], ["NetworkX", "PageRank risk scores"], ["Watchlist", "7,671 scored wallets"]];
steps.forEach(([h, sub], i) => {
  const x = 0.5 + i * 1.53, y = 1.85;
  card(s, x, y, 1.35, 1.25, `step ${h}`, "E3F1F3");
  T(s, h, { x: x + 0.1, y: y + 0.15, w: 1.15, h: 0.32, fontSize: 14, bold: true });
  T(s, sub, { x: x + 0.1, y: y + 0.5, w: 1.15, h: 0.65, fontSize: 11, color: C.text2, valign: "top" });
  if (i < steps.length - 1) arrow(s, x + 1.36, y + 0.62, x + 1.52, y + 0.62);
});
T(s, "Next", { x: 0.5, y: 3.4, w: 2, h: 0.3, fontSize: 13, bold: true, color: C.accent4 });
const nxt = ["Kafka + Spark stream", "Neo4j graph", "MongoDB alerts", "Claude explanations", "Dashboard"];
nxt.forEach((h, i) => {
  const x = 0.5 + i * 1.84;
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y: 3.75, w: 1.68, h: 0.55, fill: { color: C.background1 },
    line: { color: HEX.muted, width: 1, dashType: "dash" }, rectRadius: 0.06, objectName: `next ${h}` });
  T(s, h, { x: x + 0.08, y: 3.75, w: 1.52, h: 0.55, fontSize: 12, color: C.text2, align: "center", valign: "middle" });
});
source(s, "Every query is dry-run first with a hard byte cap; 127 GB billed so far. Streaming code exists as a local skeleton.");
s.addNotes("Solid boxes ran today. Seeds load to BigQuery; two hop queries scan about 41 GB each; the subgraph is exported to Parquet; DuckDB does EDA and an independent recount; NetworkX personalized PageRank stands in for Neo4j and writes the watchlist. Dashed boxes are next and mostly need accounts.");

// =====================================================================================
// 8. Ask it twice
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Check: two engines, two methods, the same 7,161", { placeholder: "title" });
kicker(s, "How many wallets are within 2 hops of the Bybit seeds, Feb 21 – Mar 10 2025?");
card(s, 0.5, 1.75, 4.35, 2.4, "bigquery");
card(s, 5.15, 1.75, 4.35, 2.4, "duckdb");
[["BigQuery SQL", "staged joins, hop by hop", 0.5], ["DuckDB", "recursive path walk over raw edges", 5.15]].forEach(([e, how, x]) => {
  T(s, "7,161", { x: x + 0.3, y: 1.95, w: 3.8, h: 0.95, fontFace: "Arial", fontSize: 54, bold: true });
  T(s, e, { x: x + 0.3, y: 2.95, w: 3.8, h: 0.35, fontSize: 16, bold: true, color: C.accent2 });
  T(s, how, { x: x + 0.3, y: 3.3, w: 3.8, h: 0.35, fontSize: 13, color: C.text2 });
});
T(s, "Both: 2,372 at hop 1 and 4,789 at hop 2. Neo4j Cypher will be the third check.",
  { x: 0.5, y: 4.35, w: 9.0, h: 0.35, fontSize: 14 });
s.addNotes("Same extracted edges, different traversal logic: staged SQL joins versus a recursive time-respecting path search that ignores the stored hop labels. Both apply the same pruning rules. They agree exactly.");

// =====================================================================================
// 9. Finding 1: spread over days
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Finding 1: the money spread over 10 days, not hours", { placeholder: "title" });
s.addChart(pres.charts.LINE, [
  { name: "Hop 1", labels: D.fan.labels, values: D.fan.hop1 },
  { name: "Hop 2", labels: D.fan.labels, values: D.fan.hop2 },
], Object.assign(chartBase(), {
  x: 0.4, y: 1.05, w: 6.0, h: 3.75, title: "Wallets reached (cumulative)",
  chartColors: [HEX.gold, HEX.tealData], lineSize: 2, lineDataSymbol: "none",
  showLegend: true, legendPos: "t", legendFontFace: "+mn-lt", legendFontSize: 11, legendColor: HEX.slate,
  catAxisLabelFrequency: 4, valAxisLabelFormatCode: "#,##0", catAxisTitle: "Days since exploit", showCatAxisTitle: true,
}));
T(s, "Hop 2: 4,789", { x: 4.95, y: 1.95, w: 1.35, h: 0.25, fontSize: 11, bold: true });
T(s, "Hop 1: 2,372", { x: 4.95, y: 2.95, w: 1.35, h: 0.25, fontSize: 11, bold: true });
stat(s, 6.75, 1.3, "79", "wallets reached in the first 24 hours", { w: 2.75 });
stat(s, 6.75, 2.85, "11 days", "the FBI-listed wallets kept paying out", { w: 2.75 });
source(s, "So screening has days to react, if the watchlist is refreshed during the incident.");
s.addNotes("Contradicts my prior (hours, not days). The exploiter moved about 503k ETH-eq to 42 FBI-listed wallets on day 0. Those wallets acted as a reservoir, paying out a few hundred transfers a day until March 3.");

// =====================================================================================
// 10. Finding 2: pass-through
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Finding 2: funds pass through wallets in minutes, 1:1", { placeholder: "title" });
s.addChart(pres.charts.BAR, [{ name: "Hop-1 wallets", labels: D.dwell.labels, values: D.dwell.n }], Object.assign(chartBase(), {
  x: 0.4, y: 1.05, w: 6.0, h: 3.75, barDir: "col", title: "Minutes from receiving to first sending, hop-1 wallets",
  chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 35, showValue: true, dataLabelPosition: "outEnd",
  valAxisHidden: true, valGridLine: { style: "none" },
}));
stat(s, 6.75, 1.3, `${Math.round(D.dwell.median_min)} min`, `median wait before sending on (${D.dwell.n_total.toLocaleString("en-US")} wallets)`, { w: 2.75 });
stat(s, 6.75, 2.85, "92%", "sent on 95–105% of what they received", { w: 2.75 });
source(s, "So \"fast and near 1:1\" is a cheap live signal: it can flag new pass-through wallets before any list does.");
s.addNotes("Among 2,368 ordinary user wallets at hop 1. None forwarded less than 95%. Contracts at hop 1 behaved differently (out/in about 3), which is why they are pruned.");

// =====================================================================================
// 11. Finding 3: concentration
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Finding 3: a short queue covers half the risk", { placeholder: "title" });
s.addChart(pres.charts.BAR, [{ name: "Share of propagated risk", labels: ["Top 10", "Top 50", "Top 100", "Top 500"],
  values: [14.0, 24.8, 30.6, 48.5] }], Object.assign(chartBase(), {
  x: 0.4, y: 1.05, w: 6.0, h: 3.75, barDir: "col", title: "Share of propagated risk held by the top-ranked wallets (%)",
  chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 55, showValue: true, dataLabelPosition: "outEnd",
  dataLabelFormatCode: "0.0\"%\"", valAxisHidden: true, valGridLine: { style: "none" }, valAxisMaxVal: 60,
}));
stat(s, 6.75, 1.3, "7%", "of scored wallets (top 500) hold 48.5% of the risk", { w: 2.75 });
stat(s, 6.75, 2.85, "10,000", "ETH in and out of one top conduit, to a single receiver", { w: 2.75 });
source(s, "Risk = personalized PageRank from the seeds, weighted by value (NetworkX stand-in for Neo4j).");
s.addNotes("The top conduits are all ordinary wallets that pass on what they receive. Restart weights are value-weighted: with equal weights, 2-ETH scam seeds outranked the 515k-ETH exploiter.");

// =====================================================================================
// 12. What next
pres.addSection({ title: "Next" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Next" });
s.addText("Next: go live, close the tracing gaps, check the scores", { placeholder: "title" });
const plan = [
  ["Go live", "Stream blocks through Kafka and Spark into MongoDB alerts. Replay Bybit for a demo with guaranteed hits."],
  ["Close tracing gaps", "Follow funds through DEX swaps; label exits (bridges, exchanges); value-proportional taint."],
  ["Explain and validate", "Claude explains each alert over MongoDB MCP; check facts and held-out labels."],
  ["Show it", "Neo4j graph, Streamlit dashboard, final deck and demo."],
];
plan.forEach(([h, b], i) => {
  const y = 1.2 + i * 0.85;
  s.addShape(pres.shapes.OVAL, { x: 0.5, y: y + 0.06, w: 0.5, h: 0.5, fill: { color: C.accent2 }, line: { type: "none" } });
  T(s, String(i + 1), { x: 0.5, y: y + 0.06, w: 0.5, h: 0.5, fontSize: 15, bold: true, color: C.background1, align: "center", valign: "middle" });
  T(s, h, { x: 1.2, y: y + 0.06, w: 2.4, h: 0.5, fontSize: 16, bold: true, valign: "middle" });
  T(s, b, { x: 3.65, y: y, w: 5.85, h: 0.62, fontSize: 13, color: C.text2, valign: "middle" });
});
source(s, "Needs: Alchemy key, MongoDB Atlas, Neo4j Aura (free tiers). Known fixes: unique transfer keys, daily ETH prices.");
s.addNotes("What is not working yet maps onto these steps: no live alerts (step 1); the trail stops at contracts, exits are unlabelled, taint is all-or-nothing (step 2); scores are not validated (step 3); Neo4j, MongoDB and the dashboard are not provisioned (steps 1 and 4).");

// ---------- write ----------
(async () => {
  await pres.writeFile({ fileName: OUT });
  await applyTheme(OUT, THEME);
  console.log("wrote", OUT);
})();
