// Progress-update deck. Run: node build_deck.js  (from slides/build)
const path = require("path");
const fs = require("fs");
const pptxgen = require("pptxgenjs");
const { applyTheme } = require("./apply_theme.js");

const D = JSON.parse(fs.readFileSync(path.join(__dirname, "chart_data.json"), "utf8"));
const STREAM = JSON.parse(fs.readFileSync(path.join(__dirname, "stream_status.json"), "utf8"));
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
// hex-only options (charts, shadows) — same values as THEME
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
  margin: [0.5, 0.5, 0.55, 0.5],
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.45, y: 0.22, w: 9.1, h: 0.75, fontFace: "Arial",
        fontSize: 24, bold: true, color: C.text1, valign: "middle", align: "left", margin: 0 }, text: "" } },
    { text: { text: "Follow the Money  |  Progress update", options: { x: 0.45, y: 5.25, w: 5, h: 0.25,
        fontSize: 9, color: C.accent4, margin: 0 } } },
  ],
  slideNumber: { x: 9.1, y: 5.25, w: 0.45, h: 0.25, fontSize: 9, color: HEX.muted, align: "right" },
});

const T = (slide, text, o) => slide.addText(text, Object.assign({ isTextBox: true, margin: 0, fontSize: 14, color: C.text1 }, o));
const card = (slide, x, y, w, h, name) =>
  slide.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, fill: { color: C.background2 }, line: { type: "none" },
    rectRadius: 0.08, objectName: name });
const chartBase = () => ({
  catAxisLabelColor: HEX.slate, valAxisLabelColor: HEX.slate, catAxisLabelFontFace: "+mn-lt",
  valAxisLabelFontFace: "+mn-lt", catAxisLabelFontSize: 10, valAxisLabelFontSize: 10,
  valGridLine: { color: HEX.grid, size: 0.75 }, catGridLine: { style: "none" },
  catAxisLineShow: true, valAxisLineShow: false, catAxisLineColor: HEX.grid,
  titleFontFace: "+mn-lt", titleFontSize: 12, titleColor: HEX.navy, showTitle: true,
  dataLabelFontFace: "+mn-lt", dataLabelFontSize: 9, dataLabelColor: HEX.slate,
  valAxisTitleFontFace: "+mn-lt", catAxisTitleFontFace: "+mn-lt", valAxisTitleColor: HEX.slate,
  catAxisTitleColor: HEX.slate, valAxisTitleFontSize: 10, catAxisTitleFontSize: 10,
});
const status = (slide, x, y, label, kind) => {
  // status = text label + small shape; never color alone
  const col = { built: C.accent2, partial: C.accent1, planned: C.accent4 }[kind];
  slide.addShape(pres.shapes.OVAL, { x, y: y + 0.045, w: 0.12, h: 0.12, fill: { color: col }, line: { type: "none" } });
  T(slide, label, { x: x + 0.17, y, w: 3.0, h: 0.21, fontSize: 10, bold: true, color: C.text2 });
};

// =====================================================================================
// 1. Title
pres.addSection({ title: "Overview" });
let s = pres.addSlide({ masterName: "TITLE_DARK", sectionTitle: "Overview" });
s.addText("Follow the Money: Progress Update", { placeholder: "title" });
s.addText("Real-time wallet risk scoring on Ethereum  |  Scalable Data Systems & AI Pipelines", { placeholder: "body" });
T(s, "Lam Tran", { x: 0.55, y: 4.15, w: 4, h: 0.35, fontSize: 18, bold: true, color: C.background1 });
T(s, "November 2026", { x: 0.55, y: 4.5, w: 4, h: 0.3, fontSize: 13, color: C.accent5 });
// motif: seed -> hop 1 -> hop 2 tree (as in the proposal)
const nodes = [[7.75, 1.05, 0.72, C.accent3], [6.85, 2.15, 0.44, C.accent1], [7.9, 2.65, 0.37, C.accent1],
  [8.65, 1.95, 0.44, C.accent1], [6.45, 3.35, 0.26, C.accent2], [7.15, 3.75, 0.26, C.accent2],
  [8.3, 3.6, 0.26, C.accent2], [9.05, 2.95, 0.26, C.accent2]];
const links = [[0, 1], [0, 2], [0, 3], [1, 4], [1, 5], [2, 5], [2, 6], [3, 6], [3, 7]];
links.forEach(([a, b]) => {
  const [x1, y1, r1] = nodes[a], [x2, y2, r2] = nodes[b];
  const ax = x1 + r1 / 2, ay = y1 + r1 / 2, bx = x2 + r2 / 2, by = y2 + r2 / 2;
  s.addShape(pres.shapes.LINE, { x: Math.min(ax, bx), y: Math.min(ay, by), w: Math.abs(bx - ax) || 0.001,
    h: Math.abs(by - ay), flipH: bx < ax, line: { color: C.accent4, width: 1 } });
});
nodes.forEach(([x, y, d, col], i) => s.addShape(pres.shapes.OVAL, { x, y, w: d, h: d, fill: { color: col },
  line: { type: "none" }, objectName: `motif node ${i}` }));
T(s, [{ text: "Seed   ", options: { color: C.accent3 } }, { text: "Hop 1   ", options: { color: C.accent1 } },
  { text: "Hop 2", options: { color: C.accent2 } }], { x: 6.7, y: 4.3, w: 2.6, h: 0.3, fontSize: 12, bold: true, align: "center" });
s.addNotes("Progress update on the Follow the Money project. Four parts: data model, what is built, what the data shows, and what is not working yet with the plan.");

// =====================================================================================
// 2. Where the project stands
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Overview" });
s.addText("Batch side built and checked; streaming comes next", { placeholder: "title" });
const quad = [
  ["Data model", "Eight BigQuery tables in one dataset, exported to Parquet, plus a locally scored watchlist. Grain is one transfer or one wallet.", "Built", "built"],
  ["Pipeline so far", "Labels → BigQuery hop expansion → Parquet → DuckDB EDA and PageRank → scored watchlist. " + STREAM.short, "Batch built, streaming " + STREAM.tag, "partial"],
  ["What the data shows", "7,161 wallets within 2 hops of the Bybit seeds. BigQuery and DuckDB agree exactly. Laundering wallets forward funds in about 5 minutes, nearly 1:1.", "First results", "built"],
  ["Not working yet", "No live alerts yet. Neo4j, MongoDB and Claude not provisioned. Exit labels unverified. USD values use a fixed price.", "Plan on slides 11–12", "planned"],
];
quad.forEach(([h, b, st, kind], i) => {
  const x = 0.45 + (i % 2) * 4.6, y = 1.12 + Math.floor(i / 2) * 2.0;
  card(s, x, y, 4.45, 1.85, `card ${h}`);
  T(s, h, { x: x + 0.22, y: y + 0.17, w: 4.0, h: 0.32, fontSize: 16, bold: true, color: C.accent2 });
  T(s, b, { x: x + 0.22, y: y + 0.52, w: 4.0, h: 0.95, fontSize: 13, color: C.text1, valign: "top" });
  status(s, x + 0.22, y + 1.5, st, kind);
});
s.addNotes("One-slide summary. The batch path (seed labels, BigQuery hop expansion, Parquet, EDA, graph scoring) runs end to end and has been checked twice. Streaming is a local skeleton. Neo4j, MongoDB Atlas, Claude MCP and the dashboard need accounts and are the next phase.");

// =====================================================================================
// 3. Data model: tables
pres.addSection({ title: "Data model" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data model" });
s.addText("Data model: two grains, joined on wallet address", { placeholder: "title" });
const hdr = (t) => ({ text: t, options: { bold: true, color: C.background1, fill: { color: C.text1 } } });
const rows = [
  ["seeds", "One label per (address, source)", "address, source", "2,705", "Starting set for every question"],
  ["hop1_edges", "One value transfer sent by a seed", "tx_hash, from, to, asset *", "4,547", "Q1, Q4: first hop"],
  ["hop1_nodes", "One hop-1 wallet", "address", "2,394", "First tainted time (time-respecting hop 2)"],
  ["hop2_edges", "One transfer out of a hop-1 wallet, after its first taint", "tx_hash, from, to, asset *", "13,456", "Q1: second hop"],
  ["contract_flags", "One subgraph address", "address", "10,846", "Prune contracts and hubs"],
  ["subgraph_edges", "One transfer in the pruned 2-hop graph", "tx_hash, from, to, asset *", "12,943", "Q1, Q2, Q4"],
  ["watchlist", "One scored wallet", "address", "7,671", "Q2 conduits; Q3 stream join"],
  ["alerts (planned)", "One (live transfer, matched wallet)", "tx_hash, address", "–", "Q3 analyst queue (MongoDB)"],
].map((r) => r.map((c, j) => ({ text: c, options: j === 0 ? { bold: true, fontFace: "Consolas" } : {} })));
s.addTable([[hdr("Table"), hdr("Grain"), hdr("Key"), hdr("Rows"), hdr("Role")], ...rows], {
  x: 0.45, y: 1.05, w: 9.1, colW: [1.45, 2.85, 1.85, 0.7, 2.25], fontSize: 10.5, fontFace: "Calibri", color: HEX.navy,
  border: { type: "solid", pt: 0.5, color: HEX.grid }, fill: { color: HEX.white }, rowH: 0.33, valign: "middle",
  align: "left", margin: [0.02, 0.06, 0.02, 0.06],
});
T(s, "Label, edge and node tables live in BigQuery dataset aml (US) and are exported to Parquet; the watchlist is scored locally from Parquet. Edge columns: tx_hash, block_timestamp, block_number, from, to, asset, asset_symbol, amount, source_table, hop, bybit_lineage.   * Not yet unique: two identical transfers in one transaction would collapse; adding trace_id / log_index (slide 11).",
  { x: 0.45, y: 4.5, w: 9.1, h: 0.7, fontSize: 10, color: C.text2, valign: "top" });
s.addNotes("Two grains. Edge tables are one row per value transfer (native ETH from traces, or a whitelisted ERC-20 transfer). Node tables are one row per wallet address. Address is the join key everywhere: it links the batch graph, the watchlist, and the live stream. Honest caveat: the edge key is not unique yet because I did not carry trace_id / log_index; that is on the fix list.");

// =====================================================================================
// 4. How the model answers the questions
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data model" });
s.addText("How the tables answer the four project questions", { placeholder: "title" });
const qs = [
  ["Q1", "How far does illicit money spread, and via whom?", "subgraph_edges: hop + block_timestamp; time-respecting join on hop1_nodes.first_tainted_ts",
    "2,372 wallets at hop 1 and 4,789 at hop 2 within 10 days"],
  ["Q2", "Which wallets are the main conduits?", "watchlist.ppr: personalized PageRank over subgraph_edges, restart weighted by value",
    "Top 500 wallets (7%) hold 48.5% of propagated risk"],
  ["Q3", "Which new transfers touch high-risk wallets?", "live transfer stream ⋈ watchlist (broadcast) on from / to address → alerts",
    STREAM.q3],
  ["Q4", "Bybit case study (Feb 21 – Mar 10, 2025)", "bybit_lineage flag on every edge; seeds = 51 FBI wallets + exploiter verified on-chain",
    "Exploiter received and sent about 515k ETH-eq; trail reproduced"],
];
qs.forEach(([q, ques, how, ans], i) => {
  const y = 1.05 + i * 1.02;
  card(s, 0.45, y, 9.1, 0.9, `question ${q}`);
  s.addShape(pres.shapes.OVAL, { x: 0.62, y: y + 0.2, w: 0.5, h: 0.5, fill: { color: C.accent2 }, line: { type: "none" } });
  T(s, q, { x: 0.62, y: y + 0.2, w: 0.5, h: 0.5, fontSize: 13, bold: true, color: C.background1, align: "center", valign: "middle" });
  T(s, ques, { x: 1.3, y: y + 0.1, w: 4.1, h: 0.36, fontSize: 13.5, bold: true });
  T(s, how, { x: 1.3, y: y + 0.45, w: 4.1, h: 0.4, fontSize: 10.5, color: C.text2, valign: "top" });
  T(s, ans, { x: 5.65, y: y + 0.1, w: 3.75, h: 0.7, fontSize: 13, color: C.text1, valign: "middle" });
});
s.addNotes("Each question maps to specific columns. Q1 uses the hop and time columns. Q2 uses PageRank scores in the watchlist. Q3 is the stream joined to the watchlist. Q4 is a lineage flag on every edge, so the Bybit case is just a filter.");

// =====================================================================================
// 5. Pipeline as built
pres.addSection({ title: "Pipeline" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Pipeline" });
s.addText("The pipeline as it stands", { placeholder: "title" });
const flow = (y, label, steps) => {
  T(s, label, { x: 0.45, y: y - 0.32, w: 6, h: 0.28, fontSize: 13, bold: true, color: C.accent2 });
  const w = 1.66, gap = 0.2;
  steps.forEach(([head, sub, st, kind], i) => {
    const x = 0.45 + i * (w + gap);
    card(s, x, y, w, 1.28, `step ${head}`);
    T(s, head, { x: x + 0.1, y: y + 0.08, w: w - 0.2, h: 0.42, fontSize: 12, bold: true, valign: "top" });
    T(s, sub, { x: x + 0.1, y: y + 0.5, w: w - 0.2, h: 0.52, fontSize: 9.5, color: C.text2, valign: "top" });
    status(s, x + 0.1, y + 1.02, st, kind);
    if (i < steps.length - 1)
      s.addShape(pres.shapes.CHEVRON, { x: x + w + 0.045, y: y + 0.54, w: 0.11, h: 0.2,
        fill: { color: C.accent4 }, line: { type: "none" } });
  });
};
flow(1.37, "Batch: built and run", [
  ["Label sources", "FBI IC3 list, OFAC SDN mirror, ScamSniffer", "Built", "built"],
  ["Seeds", "build_seeds.py → BigQuery aml.seeds; exploiter verified on-chain", "Built", "built"],
  ["Hop expansion", "BigQuery SQL on traces + token_transfers; time-respecting; pruned", "Built", "built"],
  ["Parquet + DuckDB", "Export subgraph; EDA; recursive recount", "Built", "built"],
  ["Risk scoring", "NetworkX personalized PageRank → watchlist (Neo4j next)", "Stand-in", "partial"],
]);
flow(3.42, "Streaming: " + STREAM.rowLabel, STREAM.steps);
s.addNotes("Batch row is real and was run today: about 127 GB scanned in BigQuery (12% of the monthly free tier), every query dry-run first with a byte cap. Risk scoring runs in NetworkX as a stand-in for Neo4j until Aura is set up. Streaming row: " + STREAM.notes);

// =====================================================================================
// 6. Design changes the data forced
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Pipeline" });
s.addText("Four design changes the data forced", { placeholder: "title" });
const dc = [
  ["401,347 ETH", "stolen in an internal call, invisible in transactions.value", "Read ETH flows from traces (top-level + internal calls)"],
  ["64%", "of token transfers involve one of 48,385 non-whitelisted tokens", "Follow 8 real assets only; spam tokens forge Transfer events"],
  ["887k ETH-eq", "at hop 2 before pruning, more than was stolen", "Contracts (DEX, solvers, routers) become endpoints, not conduits"],
  ["127 GB", "billed so far, 12% of the 1 TiB free tier", "Dry-run every query; hard byte cap; cost log per query"],
];
dc.forEach(([big, what, fix], i) => {
  const x = 0.45 + i * 2.31;
  card(s, x, 1.1, 2.16, 3.6, `change ${i + 1}`);
  T(s, big, { x: x + 0.15, y: 1.3, w: 1.9, h: 0.5, fontFace: "Arial", fontSize: 20, bold: true, color: i === 2 ? C.accent3 : C.text1 });
  T(s, what, { x: x + 0.18, y: 1.9, w: 1.85, h: 1.1, fontSize: 12.5, color: C.text2, valign: "top" });
  T(s, "Change", { x: x + 0.18, y: 3.2, w: 1.85, h: 0.25, fontSize: 11, bold: true, color: C.accent2 });
  T(s, fix, { x: x + 0.18, y: 3.45, w: 1.85, h: 1.3, fontSize: 12.5, valign: "top" });
});
s.addNotes("These came from looking at the data, not from the plan. 1) The Bybit theft itself was a contract call from a Safe wallet, so 401k ETH never shows in transactions.value. 2) Most token transfers are spam; spam contracts can emit fake Transfer events from any address, including seeds. 3) A vanity-address solver contract received 75k tainted ETH-eq and sent out 161k ETH plus $33M, polluting hop 2. 4) Cost control.");

// =====================================================================================
// 7. EDA population
pres.addSection({ title: "What the data shows" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "What the data shows" });
s.addText("EDA: a few hubs, millions of one-off wallets", { placeholder: "title" });
const stats = [["1.26M", "transactions per day (22.6M in the 18-day window)"], ["53%", "move zero ETH; 1.7% fail"],
  ["73%", "of 4.6M senders pay exactly one receiver"], ["579", "addresses with 1,000+ distinct senders (hubs)"]];
stats.forEach(([b, l], i) => {
  const y = 1.05 + i * 1.0;
  T(s, b, { x: 0.45, y, w: 1.55, h: 0.55, fontFace: "Arial", fontSize: 26, bold: true, color: C.text1 });
  T(s, l, { x: 2.05, y: y + 0.04, w: 2.55, h: 0.6, fontSize: 12.5, color: C.text2, valign: "top" });
});
s.addImage({ path: path.join(FIG, "degree_ccdf.png"), x: 4.75, y: 1.0, w: 4.8, h: 3.0, altText: "Log-log complementary CDF of in- and out-degree for all Ethereum addresses, Feb 21 to Mar 10 2025. Both fall roughly as a power law; max in-degree 802k (USDT contract)." });
T(s, "All Ethereum activity, Feb 21 – Mar 10 2025 (BigQuery, about 10 GB scanned). The heavy tail is why hop expansion must prune hubs.",
  { x: 4.75, y: 4.1, w: 4.8, h: 0.5, fontSize: 10, color: C.text2, valign: "top" });
s.addNotes("Population EDA over the whole window. Degree is heavy-tailed: most addresses touch one counterparty, while token contracts and exchange wallets touch hundreds of thousands. Without pruning, two hops through a hub reaches most of Ethereum.");

// =====================================================================================
// 8. First result: fan-out
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "What the data shows" });
s.addText("Result 1: stolen funds spread over 10 days, not hours", { placeholder: "title" });
s.addChart(pres.charts.LINE, [
  { name: "Hop 1", labels: D.fan.labels, values: D.fan.hop1 },
  { name: "Hop 2", labels: D.fan.labels, values: D.fan.hop2 },
], Object.assign(chartBase(), {
  x: 0.4, y: 1.0, w: 5.0, h: 3.55, title: "Wallets reached (cumulative), by days since exploit",
  chartColors: [HEX.gold, HEX.tealData], lineSize: 2, lineDataSymbol: "none",
  showLegend: true, legendPos: "t", legendFontFace: "+mn-lt", legendFontSize: 10, legendColor: HEX.slate,
  catAxisLabelFrequency: 4, valAxisLabelFormatCode: "#,##0", catAxisTitle: "Days since exploit", showCatAxisTitle: true,
}));
T(s, "Hop 2: 4,789", { x: 4.05, y: 1.98, w: 1.3, h: 0.25, fontSize: 10.5, bold: true, color: C.text1 });
T(s, "Hop 1: 2,372", { x: 4.05, y: 2.78, w: 1.3, h: 0.25, fontSize: 10.5, bold: true, color: C.text1 });
s.addChart(pres.charts.BAR, [{ name: "Transfers out of FBI-listed wallets", labels: D.fbi.labels, values: D.fbi.n }],
  Object.assign(chartBase(), {
    x: 5.55, y: 1.0, w: 4.05, h: 3.55, barDir: "col", title: "Daily transfers out of the 51 FBI-listed wallets",
    chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 45, showValue: true, dataLabelPosition: "outEnd",
    valAxisHidden: true, valGridLine: { style: "none" }, catAxisLabelFontSize: 9, catAxisLabelRotate: -45,
  }));
T(s, "Only 79 wallets were reached in the first 24 hours. The FBI-listed wallets acted as a reservoir, releasing funds steadily for 11 days. That gives screening days to react, provided the watchlist updates.",
  { x: 0.45, y: 4.62, w: 9.1, h: 0.55, fontSize: 12.5, color: C.text1, valign: "top" });
s.addNotes("Contradicts my prior from the proposal (hours, not days). The exploiter moved about 503k ETH-eq to 42 FBI-listed wallets on day 0. Those wallets then paid out a few hundred transfers a day until March 3. Implication: the watchlist has to be refreshed during an incident, not just once.");

// =====================================================================================
// 9. First result: pass-through signature
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "What the data shows" });
s.addText("Result 2: wallets pass funds on in minutes, almost 1:1", { placeholder: "title" });
s.addChart(pres.charts.BAR, [{ name: "Hop-1 wallets", labels: D.dwell.labels, values: D.dwell.n }], Object.assign(chartBase(), {
  x: 0.4, y: 1.0, w: 4.45, h: 3.0, barDir: "col", title: "Time from first tainted inflow to first outflow (minutes)",
  chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 35, showValue: true, dataLabelPosition: "outEnd",
  valAxisHidden: true, valGridLine: { style: "none" },
}));
s.addChart(pres.charts.BAR, [{ name: "Hop-1 wallets", labels: D.ratio.labels, values: D.ratio.n }], Object.assign(chartBase(), {
  x: 5.1, y: 1.0, w: 4.45, h: 3.0, barDir: "col", title: "ETH-eq sent out ÷ ETH-eq received",
  chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 35, showValue: true, dataLabelPosition: "outEnd",
  valAxisHidden: true, valGridLine: { style: "none" },
}));
const callout = (x, big, small) => {
  T(s, big, { x, y: 4.1, w: 1.4, h: 0.5, fontFace: "Arial", fontSize: 24, bold: true });
  T(s, small, { x: x + 1.45, y: 4.12, w: 3.0, h: 0.55, fontSize: 12, color: C.text2, valign: "middle" });
};
callout(0.45, `${Math.round(D.dwell.median_min)} min`, `median dwell across ${D.dwell.n_total.toLocaleString("en-US")} hop-1 wallets (ordinary user wallets)`);
callout(5.15, "92%", "forward 95–105% of what they received; none forward less than 95%");
T(s, "Fast and near 1:1 is a cheap per-transfer feature for the stream: it flags new pass-through wallets before they reach a list.",
  { x: 0.45, y: 4.72, w: 9.1, h: 0.4, fontSize: 12.5, valign: "top" });
s.addNotes("Among 2,368 ordinary user wallets that received Bybit funds at hop 1, the median time to forward was about 5 minutes and 92% forwarded 95 to 105% of the amount. Contracts at hop 1 had out/in around 3, which is why they are pruned. Common chunk sizes were 61, 51, 40 ETH and 49 transfers of exactly 10,000 ETH.");

// =====================================================================================
// 10. Ask it twice + conduits
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "What the data shows" });
s.addText("Same answer twice; risk sits in a few conduits", { placeholder: "title" });
card(s, 0.45, 1.05, 3.6, 3.95, "ask it twice card");
T(s, "Wallets within 2 hops of the Bybit seeds", { x: 0.65, y: 1.2, w: 3.2, h: 0.5, fontSize: 13, bold: true, color: C.accent2, valign: "top" });
[["BigQuery SQL", "staged joins"], ["DuckDB", "recursive path walk"]].forEach(([eng, how], i) => {
  const y = 1.8 + i * 1.05;
  T(s, "7,161", { x: 0.65, y, w: 1.55, h: 0.6, fontFace: "Arial", fontSize: 30, bold: true });
  T(s, [{ text: eng, options: { bold: true, breakLine: true } }, { text: how }], { x: 2.25, y: y + 0.05, w: 1.7, h: 0.55, fontSize: 12, color: C.text2 });
});
T(s, "Both: 2,372 at hop 1 + 4,789 at hop 2. Time-respecting, hubs and contracts pruned. Neo4j Cypher is the planned third method.",
  { x: 0.65, y: 3.95, w: 3.2, h: 0.95, fontSize: 11, color: C.text2, valign: "top" });
const ch = (t) => ({ text: t, options: { bold: true, color: C.background1, fill: { color: C.text1 } } });
const crow = D.conduits.slice(0, 6).map((c) => [
  { text: c.address, options: { fontFace: "Consolas" } }, String(c.hop), c.in.toLocaleString("en-US"),
  c.out.toLocaleString("en-US"), String(c.deg)]);
T(s, "Top conduits by propagated risk (PageRank)", { x: 4.3, y: 1.1, w: 5.2, h: 0.3, fontSize: 13, bold: true, color: C.accent2 });
s.addTable([[ch("Wallet"), ch("Hop"), ch("ETH-eq in"), ch("ETH-eq out"), ch("Receivers")], ...crow], {
  x: 4.3, y: 1.45, w: 5.25, colW: [1.55, 0.55, 1.05, 1.1, 1.0], fontSize: 11, fontFace: "Calibri", color: HEX.navy,
  border: { type: "solid", pt: 0.5, color: HEX.grid }, rowH: 0.3, align: "left", valign: "middle", margin: [0.02, 0.06, 0.02, 0.06],
});
T(s, "Top 10 wallets hold 14% of propagated risk, top 500 (7% of nodes) hold 48.5%. A short queue covers most of the exposure.",
  { x: 4.3, y: 3.75, w: 5.25, h: 0.6, fontSize: 12.5, valign: "top" });
T(s, "Restart weight = label severity × value sent. Equal weights let 2-ETH scam seeds outrank the 515k-ETH exploiter.",
  { x: 4.3, y: 4.4, w: 5.25, h: 0.55, fontSize: 10.5, color: C.text2, valign: "top" });
s.addNotes("Ask it twice: the key number agrees exactly between two engines with different traversal logic. Same extraction though, so the third check in Neo4j matters. The conduits are all ordinary wallets that pass on what they receive, e.g. 10,000 ETH in, 10,000 out, to one receiver.");

// =====================================================================================
// 11. Not working yet
pres.addSection({ title: "Next" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Next" });
s.addText("What is not working yet, and the fix", { placeholder: "title" });
const issues = [
  ["Streaming not run on live data", STREAM.issue, "Alchemy key; Bybit replay through Kafka as the demo path"],
  ["Neo4j, MongoDB, Claude MCP, Streamlit not set up", "No graph DB, alert store or explanations yet", "Provision Aura Free, Atlas M0, API key; port PageRank to GDS"],
  ["Exits unlabelled", "Top exit looks like the THORChain router, per a public explorer, not verified in-pipeline", "Add a service-label table (exchange, bridge, DEX)"],
  ["DEX swaps break the trail", "Contracts are endpoints, so stETH → ETH swaps end the path", "Match each transaction's in and out legs to follow swaps"],
  ["Taint is all-or-nothing", "Mixed wallets look as risky as pure ones", "Value-proportional (haircut) taint"],
  ["Edge key not unique; fixed ETH price", "Duplicate transfers can collapse; USD values approximate", "Re-extract with trace_id / log_index (+10 GB); daily prices"],
  ["Scores not validated", "No precision number yet", "20% held-out labels + hand check of 30 alerts"],
];
s.addTable([[ch("Problem"), ch("Why it matters"), ch("Plan")],
  ...issues.map(([a, b, c]) => [{ text: a, options: { bold: true } }, b, c])], {
  x: 0.45, y: 1.0, w: 9.1, colW: [2.55, 3.35, 3.2], fontSize: 10.5, fontFace: "Calibri", color: HEX.navy,
  border: { type: "solid", pt: 0.5, color: HEX.grid }, rowH: 0.48, valign: "middle", align: "left", margin: [0.03, 0.07, 0.03, 0.07],
});
s.addNotes("Ordered by how much each blocks the final demo. The first two need accounts. The labelling and DEX-swap items are the main analytical gaps: today the trail stops at any contract, including the swaps Lazarus used to turn stETH into ETH.");

// =====================================================================================
// 12. Plan to final
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Next" });
s.addText("Plan to the final demo", { placeholder: "title" });
const plan = [
  ["1", "Accounts and stores", "Neo4j Aura Free, MongoDB Atlas M0, Alchemy key. Load subgraph into Neo4j; Cypher recount (third check)."],
  ["2", "Live and replay stream", "Alchemy → Redpanda → Spark Structured Streaming ⋈ watchlist → alerts in MongoDB. Bybit replay for a demo with guaranteed hits."],
  ["3", "Better tracing", "Service labels, swap-following, haircut taint, trace_id / log_index keys, daily prices."],
  ["4", "AI step and validation", "Claude over the MongoDB MCP server explains each alert; fact-check numbers; held-out label confusion matrix."],
  ["5", "Dashboard and write-up", "Streamlit on Cloud Run: live feed, Bybit timeline, top conduits. Final deck and recorded demo."],
];
plan.forEach(([n, h, b], i) => {
  const y = 1.05 + i * 0.8;
  s.addShape(pres.shapes.OVAL, { x: 0.5, y: y + 0.08, w: 0.48, h: 0.48, fill: { color: i < 2 ? C.accent2 : C.accent4 }, line: { type: "none" } });
  T(s, n, { x: 0.5, y: y + 0.08, w: 0.48, h: 0.48, fontSize: 14, bold: true, color: C.background1, align: "center", valign: "middle" });
  T(s, h, { x: 1.15, y: y + 0.05, w: 2.4, h: 0.55, fontSize: 14, bold: true, valign: "middle" });
  T(s, b, { x: 3.6, y: y + 0.02, w: 5.95, h: 0.62, fontSize: 12.5, color: C.text2, valign: "middle" });
});
s.addNotes("Steps 1 and 2 come first because they unblock the live demo. All Google Cloud work stays on the project account; Airflow, if added for scheduling the batch steps, runs in local Docker under the same account.");

// ---------- write ----------
(async () => {
  await pres.writeFile({ fileName: OUT });
  await applyTheme(OUT, THEME);
  console.log("wrote", OUT);
})();
