// Lean final deck: one message per slide, grey everything, one accent on the focal point.
// Numbers come from final_numbers.json. Rebuild: node slides/build/build_lean.js
const path = require("path");
const fs = require("fs");
const pptxgen = require("pptxgenjs");
const { applyTheme } = require("./apply_theme.js");

const N = JSON.parse(fs.readFileSync(path.join(__dirname, "final_numbers.json"), "utf8"));
const CD = JSON.parse(fs.readFileSync(path.join(__dirname, "chart_data.json"), "utf8"));
const OUT = path.join(__dirname, "..", process.env.DECK_NAME || "Final_Presentation.pptx");

// Follow the Money theme: navy ink, slate text, teal accent, gold only on the title slide.
const INK = "0F1B2D", GREY = "5B6B80", LIGHT = "B8C5D3", RULE = "E3E8EE", ACC = "1F7A8C", BG = "FFFFFF", CARD = "EEF2F6", GOLD = "E4A11B";
const FONT = "Calibri", HEAD = "Arial";
const THEME = { name: "Follow the Money", colors: { dk1: "0F1B2D", lt1: "FFFFFF", dk2: "3A4A5E", lt2: "EEF2F6",
  accent1: "E4A11B", accent2: "1F7A8C", accent3: "C2412D", accent4: "5B6B80", accent5: "9FB3C8", accent6: "2E3E55", hlink: "1F7A8C", folHlink: "5B6B80" } };
const missing = [];
const v = (k) => { if (N[k] === null || N[k] === undefined) { missing.push(k); return `[${k}]`; }
  const x = N[k]; return typeof x === "number" ? x.toLocaleString("en-US") : String(x); };
const S = (t) => t.replace(/\{(\w+)\}/g, (_, k) => v(k));

const pres = new pptxgen();
pres.layout = "LAYOUT_16x9"; // 10 x 5.625
pres.title = "Follow the Money";
pres.author = "Lam Tran";
pres.theme = { headFontFace: HEAD, bodyFontFace: FONT };

const T = (s, text, o) => s.addText(text, Object.assign({ fontFace: FONT, fontSize: 14, color: INK, margin: 0, valign: "top" }, o));
const slide = (title) => {
  const s = pres.addSlide(); s.background = { color: BG };
  T(s, S(title), { x: 0.6, y: 0.4, w: 8.8, h: 0.8, fontSize: 22, bold: true, valign: "top", fontFace: HEAD });
  rect(s, 0, 0, 10, 0.08, INK);
  return s;
};
const rect = (s, x, y, w, h, color) => s.addShape(pres.shapes.RECTANGLE, { x, y, w, h, fill: { color }, line: { type: "none" } });
const line = (s, x1, y1, x2, y2, color, width, arrow) => s.addShape(pres.shapes.LINE, {
  x: Math.min(x1, x2), y: Math.min(y1, y2), w: Math.abs(x2 - x1) || 0.001, h: Math.abs(y2 - y1) || 0.001,
  flipH: x2 < x1, flipV: y2 < y1, line: Object.assign({ color, width: width || 1 }, arrow ? { endArrowType: "triangle" } : {}) });
// big number + caption
const stat = (s, x, y, w, big, cap, color, size) => {
  T(s, S(big), { x, y, w, h: 0.7, fontSize: size || 36, bold: true, fontFace: HEAD, color: color || INK, valign: "bottom" });
  T(s, S(cap), { x, y: y + 0.78, w, h: 0.7, fontSize: 13, color: GREY });
};
// vertical bars drawn as shapes: items [{label, value, color, valueText}]
const bars = (s, items, x, y, w, h, o = {}) => {
  const max = o.max || Math.max(...items.map((d) => d.value));
  const slot = w / items.length, bw = slot * (o.barFrac || 0.55);
  line(s, x, y + h, x + w, y + h, RULE, 1);
  items.forEach((d, i) => {
    const bh = Math.max(d.value / max * (h - 0.45), d.value > 0 ? 0.03 : 0), bx = x + i * slot + (slot - bw) / 2;
    if (bh > 0) rect(s, bx, y + h - bh, bw, bh, d.color || LIGHT);
    T(s, d.valueText || d.value.toLocaleString("en-US"), { x: bx - 0.3, y: y + h - bh - 0.38, w: bw + 0.6, h: 0.34,
      fontSize: o.vsize || 16, bold: true, color: d.color === ACC ? ACC : INK, align: "center", valign: "bottom" });
    T(s, d.label, { x: x + i * slot, y: y + h + 0.08, w: slot, h: 0.5, fontSize: 12, color: GREY, align: "center" });
  });
};
const NOTES = [];
const notes = (s, t) => NOTES.push({ s, text: S(t).replace(/^\[[^\]]*\]\n/, "") });
const WPM = 150, DEMO_S = 165;
const DEMO = [
  "DEMO in Streamlit (about 2:45). Ten minutes before: start Docker Desktop and ollama, then bash infra/demo_up.sh (containers, Spark stream job, live listener, dashboard). Warm the model with one question. Open http://localhost:8501.",
  "1. Live feed (45 s): the red LIVE bar ticks every second and a new mainnet block lands every 12 s. Point at transfers scored by Spark in the last 10 minutes, the alerts panel under it, and Kafka-to-alert latency.",
  "2. Incident replay (30 s): the Bybit week plays forward on its own, 4 hours a second, through the same Spark job. Alerts pile up by 6-hour window; the counters show wallets reached and wallets caught.",
  "3. Graph (45 s): click a top conduit in the table. The paths from the Bybit seeds come from Neo4j; the orange node is the THORChain router. Open the profile document from MongoDB.",
  "4. Ask the analyst (45 s): ask 'How many wallets have risk_score >= 0.9?'. The local model calls the MongoDB MCP tool, and the page shows the tool call and the answer. Ask it first and talk over the wait, then close on the recommendation.",
].join("\n");
const mmss = (x) => { const r = Math.round(x); return `${Math.floor(r / 60)}:${String(r % 60).padStart(2, "0")}`; };

// ---------------------------------------------------------------- 1. Title
let s = pres.addSlide(); s.background = { color: INK };
rect(s, 0.6, 1.75, 0.6, 0.06, GOLD);
T(s, "Follow the Money", { x: 0.6, y: 1.95, w: 5.6, h: 0.9, fontSize: 40, bold: true, color: BG, fontFace: HEAD });
T(s, "Scoring Ethereum wallets for laundering risk, from history to live blocks", { x: 0.6, y: 2.85, w: 5.4, h: 0.8, fontSize: 17, color: "9FB3C8" });
T(s, "Lam Tran", { x: 0.6, y: 4.3, w: 5, h: 0.3, fontSize: 15, bold: true, color: BG });
T(s, "Scalable Data Systems & AI Pipelines  |  December 2026", { x: 0.6, y: 4.6, w: 5.5, h: 0.3, fontSize: 12, color: "9FB3C8" });
{ // seed -> hop 1 -> hop 2 motif from the original deck
  const nodes = [[7.75, 1.05, 0.72, "C2412D"], [6.85, 2.15, 0.44, GOLD], [7.9, 2.65, 0.37, GOLD], [8.65, 1.95, 0.44, GOLD],
    [6.45, 3.35, 0.26, ACC], [7.15, 3.75, 0.26, ACC], [8.3, 3.6, 0.26, ACC], [9.05, 2.95, 0.26, ACC]];
  [[0, 1], [0, 2], [0, 3], [1, 4], [1, 5], [2, 5], [2, 6], [3, 6], [3, 7]].forEach(([p, q]) => {
    const [x1, y1, r1] = nodes[p], [x2, y2, r2] = nodes[q];
    line(s, x1 + r1 / 2, y1 + r1 / 2, x2 + r2 / 2, y2 + r2 / 2, GREY, 1);
  });
  nodes.forEach(([x, y, d, col]) => s.addShape(pres.shapes.OVAL, { x, y, w: d, h: d, fill: { color: col }, line: { type: "none" } }));
}
notes(s, "[0:00-0:15]\nThis is Follow the Money. I built a pipeline that follows stolen crypto through Ethereum and scores wallets for laundering risk, first on 90 days of history and then on live blocks.");

// ---------------------------------------------------------------- 2. Problem
s = slide("The Bybit money reached {wallets_2hop} wallets, and no list named any of them");
{
  // money flow: exploiter -> hop 1 -> hop 2 -> exchange
  const nodes = [["Bybit exploiter", "Feb 21, 2025", "$1.5B stolen"], ["Hop 1", "{wallets_hop1} wallets", "{hop1_unlisted_eth_eq} ETH-eq"],
    ["Hop 2", "{wallets_hop2} wallets", ""], ["Exchange deposit", "credit, hold or report", "decided in seconds"]];
  nodes.forEach(([h, a, b], i) => {
    const x = 0.6 + i * 2.25, y = 1.55;
    rect(s, x, y, 1.85, 0.06, i === 0 ? INK : LIGHT);
    T(s, h, { x, y: y + 0.15, w: 2.0, h: 0.32, fontSize: 15, bold: true });
    T(s, S(a), { x, y: y + 0.5, w: 2.0, h: 0.28, fontSize: 13, color: GREY });
    if (b) T(s, S(b), { x, y: y + 0.78, w: 2.0, h: 0.28, fontSize: 13, color: GREY });
    if (i < 3) line(s, x + 1.92, y + 0.03, x + 2.18, y + 0.03, LIGHT, 1.25, true);
  });
}
line(s, 0.6, 2.85, 9.4, 2.85, RULE, 0.75);
T(s, "0", { x: 0.6, y: 3.05, w: 1.4, h: 1.2, fontSize: 80, bold: true, color: ACC, valign: "middle" });
T(s, S("of the {wallets_2hop} wallets two hops past the exploiter and the 51 FBI wallets sat on any list when the money arrived"),
  { x: 2.0, y: 3.2, w: 3.4, h: 0.95, fontSize: 15, valign: "middle" });
T(s, S("Exchange compliance analysts screen each deposit against those lists. The FBI list came Feb 26, five days after the theft."),
  { x: 5.9, y: 3.15, w: 3.5, h: 1.05, fontSize: 14, color: GREY, valign: "middle" });
notes(s, "[0:15-0:45]\nOn February 21, 2025, Lazarus stole about 1.5 billion dollars from Bybit. Follow the money: from the exploiter and the 51 wallets the FBI later listed, it reached {wallets_2hop} more wallets within two hops. Hop-1 wallets alone received {hop1_unlisted_eth_eq} ETH-equivalent. Exchanges screen each deposit against lists of known bad wallets, and zero of these wallets were on a list. The FBI list came five days later. My question: can a graph name these wallets before the list does?");

// ---------------------------------------------------------------- 2b. Data
s = slide("Public data gives {bronze_rows} transfers of history, {seeds_total_nov} seed wallets and a live feed");
{
  const C3 = [["History", "{bronze_rows}", "transfers, Jan-Mar 2025", "BigQuery crypto_ethereum traces and token transfers, plus {contracts_rows} contract addresses. {bq_export_gb} GB billed once; {bronze_gb} GB Parquet on GCS."],
    ["Labels", "{seeds_total_nov}", "seed wallets", "FBI {seeds_fbi}, OFAC {seeds_ofac}, ScamSniffer {seeds_scamsniffer}, pulled from the public lists. {exits_n} named exits from explorer labels."],
    ["Live", "{blocks_per_day}", "blocks a day", "Public Ethereum RPC over WebSocket, about {pop_tx_per_day} transactions a day, priced with Binance daily closes."]];
  C3.forEach(([h, big, unit, body], i) => {
    const x = 0.6 + i * 3.0;
    rect(s, x, 1.5, 2.65, 0.05, i === 0 ? ACC : LIGHT);
    T(s, h, { x, y: 1.65, w: 2.7, h: 0.3, fontSize: 13, bold: true, color: GREY });
    T(s, S(big), { x, y: 1.95, w: 2.7, h: 0.6, fontSize: 30, bold: true, color: i === 0 ? ACC : INK, fontFace: HEAD, valign: "bottom" });
    T(s, S(unit), { x, y: 2.58, w: 2.7, h: 0.3, fontSize: 13, bold: true });
    T(s, S(body), { x, y: 2.92, w: 2.65, h: 1.0, fontSize: 11.5, color: GREY });
  });
  line(s, 0.6, 4.0, 9.4, 4.0, RULE, 0.75);
  T(s, "Hard parts", { x: 0.6, y: 4.12, w: 1.4, h: 0.3, fontSize: 12, bold: true, color: GREY });
  T(s, "The 401,347 ETH theft is an internal call, so only traces hold it.  Spam tokens fake transfers.  OFAC delistings change labels, so every label carries dates.",
    { x: 2.0, y: 4.12, w: 7.4, h: 0.6, fontSize: 12 });
}
notes(s, "[x]\nThree kinds of public data. History: BigQuery's Ethereum dataset, {bronze_rows} transfers for January to March 2025, exported once. Labels: {seeds_total_nov} seed wallets from the FBI, OFAC and ScamSniffer lists. Live: about {blocks_per_day} blocks a day from a public node. The hard parts: the theft was an internal call, so only traces hold it; spam tokens fake transfers; and lists change, so labels carry dates.");

// ---------------------------------------------------------------- 3. Architecture
s = slide("Batch builds the watchlist, and the stream scores every new transfer against it");
{
  const box = (x, y, w, h, head, sub, focus) => {
    s.addShape(pres.shapes.RECTANGLE, { x, y, w, h, fill: { color: BG }, line: { color: focus ? ACC : LIGHT, width: focus ? 1.75 : 1 } });
    T(s, head, { x: x + 0.1, y: y + 0.08, w: w - 0.2, h: 0.28, fontSize: 12.5, bold: true, color: focus ? ACC : INK });
    T(s, S(sub), { x: x + 0.1, y: y + 0.38, w: w - 0.2, h: h - 0.42, fontSize: 10.5, color: GREY });
  };
  T(s, "BATCH  |  90 days of history, Google Cloud", { x: 0.6, y: 1.4, w: 5, h: 0.25, fontSize: 10.5, bold: true, color: GREY, charSpacing: 1 });
  const by = 1.7, bh = 0.95, bw = 1.6, gap = 0.2;
  const B = [["BigQuery", "public Ethereum, Jan-Mar 2025"], ["Bronze  GCS", "{bronze_rows} raw transfers, {bronze_gb} GB"],
    ["Silver  Spark", "deduped, priced, {silver_addresses_rows} addresses"], ["Gold  Spark", "3-hop graph, features, watchlist"],
    ["Neo4j  Atlas", "Aura and Atlas: PageRank, paths, profiles"]];
  B.forEach(([h, sub], i) => {
    const x = 0.6 + i * (bw + gap);
    box(x, by, bw, bh, h, sub, i === 3);
    if (i < B.length - 1) line(s, x + bw + 0.02, by + bh / 2, x + bw + gap - 0.02, by + bh / 2, LIGHT, 1.25, true);
  });
  T(s, "STREAM  |  live mainnet blocks, local Docker", { x: 0.6, y: 3.12, w: 5, h: 0.25, fontSize: 10.5, bold: true, color: GREY, charSpacing: 1 });
  const sy = 3.45;
  const St = [["Public RPC", "{blocks_per_day} blocks a day"], ["Redpanda", "Kafka API, buffer and replay"], ["Spark Streaming", "join each transfer to the watchlist"],
    ["MongoDB alerts", "stored in seconds"], ["Ollama + MCP", "local model explains each alert"]];
  St.forEach(([h, sub], i) => {
    const x = 0.6 + i * (bw + gap);
    box(x, sy, bw, bh, h, sub, i === 2);
    if (i < St.length - 1) line(s, x + bw + 0.02, sy + bh / 2, x + bw + gap - 0.02, sy + bh / 2, LIGHT, 1.25, true);
  });
  // watchlist hand-off: gold -> spark streaming
  const gx = 0.6 + 3 * (bw + gap) + bw / 2, sx = 0.6 + 2 * (bw + gap) + bw / 2;
  line(s, gx, by + bh, gx, 3.0, ACC, 1.75);
  line(s, gx, 3.0, sx, 3.0, ACC, 1.75);
  line(s, sx, 3.0, sx, sy - 0.02, ACC, 1.75, true);
  T(s, "watchlist", { x: sx + 0.1, y: 2.73, w: 1.3, h: 0.25, fontSize: 11, bold: true, color: ACC });
}
T(s, S("Why Spark: {bronze_rows} rows and a {spark_shuffle_gb} GB shuffle are past one laptop.\nWhy each store: Neo4j for paths and PageRank, Atlas for key lookups and search, Parquet and DuckDB for column scans."), { x: 0.6, y: 4.6, w: 8.8, h: 0.6, fontSize: 12, color: GREY });
notes(s, "[x]\nTwo lanes share one watchlist. Batch runs on Google Cloud. I export 90 days from BigQuery once, {bronze_gb} GB, into bronze on Cloud Storage. Spark on Dataproc cleans it into silver, then builds gold: a 3-hop graph from the seeds, wallet features and the watchlist. Spark, because one table shuffles {spark_shuffle_gb} GB, and the 90-day walk takes {gold_hops_runtime_90d_min} minutes on the cluster. Gold loads into one store per access pattern: Neo4j for paths and PageRank, Atlas for wallet profiles and alerts, DuckDB for backtest scans. The stream runs in Docker on my laptop. New blocks go into Redpanda, which speaks the Kafka API and replays by offset. Spark Streaming joins each transfer to the watchlist, the arrow in the middle, and writes alerts to MongoDB keyed by transaction, wallet and type, so a rerun never doubles one. A local model explains each alert through a read-only MongoDB MCP server, so no data leaves the machine.");

// ---------------------------------------------------------------- 3b. EDA: shape and quality
s = slide("Most Ethereum activity is noise, so silver keeps value and the walk stops at hubs");
s.addImage({ path: path.join(__dirname, "..", "..", "figures", "degree_ccdf.png"), x: 0.5, y: 1.35, w: 5.3, h: 5.3 * 800 / 1280,
  altText: "Degree distribution, log-log: 73% of senders have one receiver, a few hubs reach up to 802k counterparties" });
{
  const Q = [["{zero_value_pct}%", "of transactions move zero value (18 days)", "keep value-bearing transfers"],
    ["{nonwhitelist_token_pct}%", "of token transfers use unknown tokens (18 days)", "follow ETH and 8 real assets"],
    ["{hubs_500_90d}", "hubs pay 500+ receivers (90 days); the top one has {max_in_degree}", "the walk stops at hubs and contracts"]];
  Q.forEach(([big, what, act], i) => {
    const y = 1.35 + i * 1.12;
    T(s, S(big), { x: 6.2, y, w: 1.5, h: 0.5, fontSize: 24, bold: true, fontFace: HEAD, valign: "bottom", color: i === 2 ? ACC : INK });
    T(s, S(what), { x: 7.7, y: y + 0.02, w: 1.8, h: 0.5, fontSize: 11, color: GREY, valign: "bottom" });
    T(s, S(act), { x: 6.2, y: y + 0.56, w: 3.3, h: 0.3, fontSize: 12.5, bold: true });
  });
}
T(s, S("Silver on all {bronze_rows} transfers: {dust_rows_90d} dust rows dropped, {dup_keys_90d} duplicate keys, {missing_prices_90d} missing prices."),
  { x: 0.6, y: 4.85, w: 8.8, h: 0.3, fontSize: 12, color: GREY });
notes(s, "[x]\nThe EDA shaped the cleaning. {zero_value_pct}% of transactions move no value. {nonwhitelist_token_pct}% of token transfers use unknown tokens, mostly spam, so I follow ETH and 8 real assets. Degree is extremely skewed: most senders pay one receiver, and {hubs_500_90d} hubs pay more than 500. The extreme outlier, the USDT contract, has {max_in_degree} senders. Without a stop, two hops reach most of the chain, so the walk stops at hubs. Silver drops {dust_rows_90d} dust rows and finds zero duplicate keys and zero missing prices.");

// ---------------------------------------------------------------- 4. Speed of the money
s = slide("The money reached {reach_24h} wallets in a day and {reach_7d} in a week");
{
  const labels = CD.fan.labels, tot = CD.fan.hop1.map((a, i) => a + CD.fan.hop2[i]);
  s.addChart(pres.charts.LINE, [{ name: "Wallets reached", labels: labels.map((l) => (Number.isInteger(+l) && +l % 2 === 0 ? l : "")), values: tot }], {
    x: 0.5, y: 1.3, w: 6.0, h: 3.7, chartColors: [ACC], lineSize: 2.5, lineDataSymbol: "none", showLegend: false,
    catAxisLabelColor: GREY, valAxisLabelColor: GREY, catAxisLabelFontFace: FONT, valAxisLabelFontFace: FONT,
    catAxisLabelFontSize: 11, valAxisLabelFontSize: 11, valAxisLabelFormatCode: "#,##0", valAxisMaxVal: 8000,
    valGridLine: { color: "EEEEEE", size: 0.5 }, catGridLine: { style: "none" }, catAxisLineColor: RULE, valAxisLineShow: false,
    showCatAxisTitle: true, catAxisTitle: "Days since the theft", catAxisTitleColor: GREY, catAxisTitleFontSize: 11, catAxisTitleFontFace: FONT,
  });
}
stat(s, 6.9, 1.4, 2.6, "{reach_24h}", "wallets after 24 hours", GREY, 30);
stat(s, 6.9, 2.6, 2.6, "{reach_7d}", "wallets after 7 days", ACC, 30);
T(s, "A watchlist built once on day one misses most of the spread. It has to refresh while the incident runs.", { x: 6.9, y: 3.9, w: 2.6, h: 1.1, fontSize: 13 });
notes(s, "[2:20-2:40]\nThe money moves fast and keeps moving. {reach_24h} wallets in the first day, {reach_72h} by day three, {reach_7d} in a week. The FBI-listed wallets paid out on 11 straight days. So a one-time snapshot is stale within a day, and the watchlist refreshes during the incident.");

// ---------------------------------------------------------------- 5. Pass-through signature
s = slide("Laundering wallets pass the money on within minutes, at {sig_lift}x the normal rate");
{
  const d = CD.dwell, under30 = d.n.slice(0, 5).reduce((x, y) => x + y, 0);
  bars(s, d.labels.map((l, i) => ({ label: l, value: d.n[i], color: i < 5 ? ACC : LIGHT })), 0.5, 1.55, 5.6, 2.9, { vsize: 12, barFrac: 0.7 });
  T(s, S(`Minutes before a hop-1 wallet sends the money on (${d.n_total.toLocaleString("en-US")} wallets, median {dwell_median_min} min)`),
    { x: 0.5, y: 1.25, w: 5.8, h: 0.3, fontSize: 12, color: GREY });
}
stat(s, 6.6, 1.4, 2.9, "{q4_hop1_pct}%", "of Bybit hop-1 wallets forward 95-105% of what they got within 30 min", ACC, 30);
stat(s, 6.6, 2.75, 2.9, "{pop_sig_pct}%", "of all {pop_wallets} wallets with 1+ ETH do the same", INK, 30);
T(s, "So the stream applies it only to wallets paid by a watchlist wallet.", { x: 6.6, y: 4.1, w: 2.9, h: 0.6, fontSize: 12.5 });
notes(s, "[2:40-3:05]\nThis is the behavioural signal. {q4_hop1_pct}% of Bybit hop-1 wallets forward almost exactly what they received within 30 minutes. The median wallet holds the money {dwell_median_min} minutes. Across all {pop_wallets} wallets with at least 1 ETH, {pop_sig_pct}% do the same, so the lift is {sig_lift} times. On its own the pattern is too common. Combined with the graph it catches unlisted wallets one hop past the watchlist.");

// ---------------------------------------------------------------- 5b. Ask it five times
s = slide("Five engines return the same {wallets_2hop} wallets within two hops of the 52 Bybit seeds");
{
  const E = [["BigQuery SQL", "{wallets_2hop}", "staged joins"], ["DuckDB", "{wallets_2hop}", "path walk on Parquet"],
    ["Spark SQL", "{q3_count}", "Dataproc, {q3_cost}"], ["Neo4j Cypher", "{q5_count}", "{q5_cost}"], ["Atlas MQL", "{q10_count}", "$graphLookup, {q10_cost}"]];
  E.forEach(([h, n, sub], i) => {
    const x = 0.6 + i * 1.78, y = 1.6;
    s.addShape(pres.shapes.RECTANGLE, { x, y, w: 1.62, h: 1.9, fill: { color: CARD }, line: { type: "none" } });
    T(s, h, { x: x + 0.12, y: y + 0.15, w: 1.4, h: 0.3, fontSize: 13, bold: true, color: GREY });
    T(s, S(n), { x: x + 0.12, y: y + 0.55, w: 1.4, h: 0.6, fontSize: 28, bold: true, color: ACC, fontFace: HEAD, valign: "middle" });
    T(s, S(sub), { x: x + 0.12, y: y + 1.25, w: 1.42, h: 0.55, fontSize: 11, color: GREY });
  });
}
T(s, S("Seeds: the exploiter plus 51 FBI wallets. {wallets_hop1} hop-1 + {wallets_hop2} hop-2, time-respecting, hubs and contracts pruned. On raw edges, unpruned, MQL gives {graphlookup_raw}."),
  { x: 0.6, y: 3.85, w: 8.8, h: 0.6, fontSize: 14 });
notes(s, "[3:05-3:30]\nBefore the results, the check. The 2-hop count is computed five ways on three kinds of store. BigQuery SQL and a DuckDB path walk give {wallets_2hop}. Spark SQL on Dataproc over the 90-day bronze gives {q3_count}. Cypher in Neo4j Aura gives {q5_count}. MQL graphLookup in Atlas gives {q10_count}. All five agree. Without the time and hub rules, graphLookup on raw edges gives {graphlookup_raw}, so the pruning matters.");

// ---------------------------------------------------------------- 5c. Heavy queries
s = slide("The heavy queries run where the data lives, and each is checked by a second engine");
s.addTable([
  ["", "What it computes", "Checked against", "Runtime"],
  ["Spark SQL", "3-hop walk in time order, hubs pruned", "BigQuery, DuckDB: 7,161", "308 s"],
  ["Spark SQL", "Windows: dwell, out/in, {pop_wallets} wallets", "10 wallets hand-checked", "993 s"],
  ["Neo4j Cypher", "PageRank, shortest paths to THORChain", "Top-20 overlap {pagerank_overlap_top20}", "0.3 s"],
  ["Spark Streaming", "Watermarked stream-stream join", "DuckDB join on replay: 2,000 = 2,000", "seconds"],
  ["Atlas Search", "Full text and facets on explanations", "Facets sum to hits", "0.5 s"],
].map((r, i) => r.map((t, j) => ({ text: S(t), options: { bold: i === 0 || j === 0, color: i === 0 || j === 0 ? INK : GREY } }))),
{ x: 0.6, y: 1.35, w: 8.8, colW: [1.6, 3.6, 2.4, 1.2], fontSize: 12, fontFace: FONT, rowH: 0.42,
  border: [{ type: "none" }, { type: "none" }, { pt: 0.5, color: RULE }, { type: "none" }] });
T(s, S("{scale_time_x}x"), { x: 0.6, y: 4.35, w: 1.1, h: 0.6, fontSize: 30, bold: true, color: ACC, fontFace: HEAD, valign: "middle" });
T(s, S("the time for {scale_rows_x}x the rows: gold hops took {gold_hops_runtime_jan_min} min for one month and {gold_hops_runtime_90d_min} min for {gold_rows_90d} edges, same 12 vCPU."),
  { x: 1.75, y: 4.35, w: 7.6, h: 0.6, fontSize: 13, valign: "middle" });
notes(s, "[x]\nThe heavy work runs where the data lives. Spark does the 3-hop walk and the window functions over millions of wallets. Neo4j runs PageRank and shortest paths. Spark Streaming runs a watermarked stream-stream join, and its alerts equal the same join in DuckDB, 2,000 for 2,000. Every query has a second engine checking it. And it scales: {scale_rows_x} times the rows took {scale_time_x} times the time.");

// ---------------------------------------------------------------- 6. Backtest A
s = slide("Seeded with the exploiter alone, the graph flagged all 51 FBI wallets a median {lead_days} days before the FBI list");
bars(s, [{ label: "Hop 1", value: N.fbi_hop1, color: ACC }, { label: "Within 2 hops", value: N.fbi_hop2 },
  { label: "Within 3 hops", value: N.fbi_hop3 }, { label: "List matching", value: 0 }], 0.6, 1.5, 5.6, 3.0, { max: 51, vsize: 18 });
T(s, "FBI wallets flagged before the Feb 26 list, of 51", { x: 0.6, y: 1.25, w: 5.6, h: 0.3, fontSize: 12, color: GREY });
stat(s, 6.8, 1.4, 2.7, "{lead_days} days", "median lead over the FBI list", ACC, 34);
stat(s, 6.8, 2.75, 2.7, "{exploiter_to_fbi_usd}", "the exploiter sent straight to {exploiter_to_fbi_wallets} FBI wallets on day 0 ({exploiter_to_fbi_eth_eq} ETH-eq)", INK, 26);
notes(s, "[3:30-4:05]\nThe main result. I seeded the graph with the exploiter address only, known at 14:16 UTC on February 21. The 51 FBI addresses are the held-out answer key. The exploiter sent {exploiter_to_fbi_eth_eq} ETH-equivalent straight to {exploiter_to_fbi_wallets} of them on day 0, so hop 1 already flags {fbi_hop1} of 51. Within three hops the graph flags all {fbi_hop3}. The median lead over the FBI list is {lead_days} days. List matching flags zero before February 26.");

// ---------------------------------------------------------------- 7. Queue
s = slide("The top {queue_day} wallets by taint hold all 51 FBI wallets, a {queue_cut_x}x smaller queue");
bars(s, [{ label: "Top by taint", value: N.queue_day, color: ACC }, { label: "Flag everyone downstream", value: N.naive_day }],
  0.6, 1.5, 4.6, 3.0, { vsize: 20 });
T(s, "Wallets an analyst reviews before Feb 26", { x: 0.6, y: 1.25, w: 4.6, h: 0.3, fontSize: 12, color: GREY });
stat(s, 5.9, 1.4, 3.5, "{phemex_n} of {phemex_n}", "Phemex laundering wallets found, {phemex_lead_h} hours before the published list", INK, 34);
T(s, "Second incident, Jan 23 2025, run with every setting frozen from Bybit.", { x: 5.9, y: 2.95, w: 3.5, h: 0.6, fontSize: 13, color: GREY });
notes(s, "[x]\nAn analyst cannot review thousands of wallets. Ranked by tainted ETH, the top {fbi_top51_k} hold {fbi_top51} of the FBI wallets and the top {queue_day} hold all 51. Flagging everyone downstream means {naive_day} wallets, {queue_cut_x} times the work. The PageRank risk score did not rank well here, precision zero, so the queue uses taint. With settings frozen on Bybit, the Phemex hack found all {phemex_n} laundering wallets, {phemex_lead_h} hours early.");

// ---------------------------------------------------------------- 8. Live + AI
s = slide("Live transfers score in {p50_s} seconds, and the model cites {ai_wrong} wrong numbers in {ai_cited}");
line(s, 5.0, 1.4, 5.0, 4.8, RULE, 0.75);
T(s, "Live stream, local run", { x: 0.6, y: 1.3, w: 4, h: 0.3, fontSize: 13, bold: true, color: GREY });
stat(s, 0.6, 1.7, 4.0, "{p50_s} s", "median from Kafka ingest to a stored alert, n = {live_alerts} live alerts; p95 {p95_s} s", ACC, 36);
stat(s, 0.6, 3.1, 4.0, "{alerts_atlas} = {alerts_gcs}", "alerts in MongoDB and in the Parquet archive on the Bybit replay", INK, 26);
T(s, "Explanations", { x: 5.4, y: 1.3, w: 4, h: 0.3, fontSize: 13, bold: true, color: GREY });
stat(s, 5.4, 1.7, 4.0, "{ai_wrong} of {ai_cited}", "wrong numbers in {ai_n} explanations by {ai_model}, each traced to its source facts", ACC, 36);
stat(s, 5.4, 3.1, 4.0, "{ai_clean_pct} of {ai_n}", "explanations with zero errors on every checked field", INK, 26);
notes(s, "[x]\nThe live path, run in Docker on live mainnet: a transfer goes from Kafka to a stored alert in {p50_s} seconds at the median, over {live_alerts} live alerts. On the Bybit replay, MongoDB and the Parquet archive both hold {alerts_atlas} alerts, so nothing is lost or doubled. For explanations, code reads each alert's facts through the read-only MongoDB MCP server and {ai_model} writes the narrative. Across {ai_n} explanations it cited {ai_cited} numbers, and none were wrong.");

// ---------------------------------------------------------------- 9. Recommendation
s = slide("Refresh the graph watchlist hourly during an incident and send the top {queue_day} to analysts");
{
  const R = [["{lead_days} days", "median lead over the FBI list", "{fbi_hop3} of 51 FBI wallets flagged within 3 hops of one seed address"],
    ["{queue_cut_x}x", "smaller review queue", "top {queue_day} by taint hold all 51"],
    ["{p50_s} s", "from Kafka to a stored alert", "0 wrong numbers in 100 checked explanations"]];
  R.forEach(([big, a, b], i) => {
    const x = 0.6 + i * 3.0;
    rect(s, x, 1.55, 2.6, 0.05, i === 0 ? ACC : LIGHT);
    T(s, S(big), { x, y: 1.75, w: 2.7, h: 0.75, fontSize: 36, bold: true, color: i === 0 ? ACC : INK, valign: "bottom" });
    T(s, S(a), { x, y: 2.58, w: 2.7, h: 0.3, fontSize: 14, bold: true });
    T(s, S(b), { x, y: 2.92, w: 2.6, h: 0.7, fontSize: 12.5, color: GREY });
  });
}
T(s, "Next: exchange and bridge exit labels, tracing swaps through DEX contracts, and more incidents.", { x: 0.6, y: 4.3, w: 8.8, h: 0.4, fontSize: 13, color: GREY });
notes(s, "[5:00-5:20]\nMy recommendation for an exchange compliance team: during an incident, refresh the graph watchlist every hour, a cadence set by the day-one spread and still to be tested, and send the top {queue_day} wallets by taint to analysts, each with its explanation. That flags laundering wallets {lead_days} days before the list, keeps the queue {queue_cut_x} times smaller, and scores live deposits in seconds. Next are exit labels, swap tracing and more incidents. Now the demo.");

// ---------------------------------------------------------------- Appendix
s = slide("Appendix: grain and key of each gold object");
s.addTable([
  ["Object", "Store", "Grain", "Key"],
  ["transfers", "silver, GCS", "one value transfer", "tx_hash + trace or log position"],
  ["hop_edges", "gold, GCS", "one transfer in an expansion", "(edge_id, incident_id)"],
  ["wallet_features", "gold, GCS", "one wallet per incident", "(address, incident_id)"],
  ["watchlist", "gold, GCS", "one wallet", "address"],
  ["Wallet -[SENT]-> Wallet", "gold, Neo4j", "one sender-receiver pair", "Wallet.address"],
  ["aml.alerts", "gold, MongoDB", "one alert", "(tx_hash, address, alert_type)"],
].map((r, i) => r.map((c) => ({ text: c, options: { bold: i === 0, color: i === 0 ? INK : GREY } }))),
{ x: 0.6, y: 1.3, w: 8.8, colW: [2.4, 1.5, 2.4, 2.5], fontSize: 11, fontFace: FONT, rowH: 0.4,
  border: [{ type: "none" }, { type: "none" }, { pt: 0.5, color: RULE }, { type: "none" }] });

s = slide("Appendix: ten queries across five engines");
s.addTable([["#", "Engine", "Question", "Cost"], ...N.queries.map(([q, , eng, qq, ck]) => [q, eng, qq, v(ck)])]
  .map((r, i) => r.map((t) => ({ text: String(t), options: { bold: i === 0, color: i === 0 ? INK : GREY } }))),
{ x: 0.6, y: 1.25, w: 8.8, colW: [0.5, 1.3, 4.6, 2.4], fontSize: 10.5, fontFace: FONT, rowH: 0.34,
  border: [{ type: "none" }, { type: "none" }, { pt: 0.5, color: RULE }, { type: "none" }] });

{
  let t = 0; const lines = ["# Talk and demo script", "", "Generated by slides/build/build_lean.js from the deck's speaker notes. Timings assume " + WPM + " words a minute.", ""];
  NOTES.forEach(({ s, text }, i) => {
    const sec = Math.max(12, text.split(/\s+/).length / WPM * 60), tag = `[${mmss(t)}-${mmss(t + sec)}]`;
    const extra = i === NOTES.length - 1 ? "\n\n" + DEMO : "";
    s.addNotes(tag + "\n" + text + extra);
    lines.push(`## Slide ${i + 1}  ${tag}`, "", text, "");
    t += sec;
  });
  lines.push(`## Demo  [${mmss(t)}-${mmss(t + DEMO_S)}]`, "", DEMO, "", `Total: ${mmss(t + DEMO_S)}`);
  fs.writeFileSync(path.join(__dirname, "..", "..", "docs", "recording_script.md"), lines.join("\n") + "\n");
  console.log("talk", mmss(t), "+ demo", mmss(DEMO_S), "=", mmss(t + DEMO_S));
}
pres.writeFile({ fileName: OUT }).then(async () => {
  await applyTheme(OUT, THEME);
  console.log("wrote", OUT);
  const m = [...new Set(missing)];
  console.log(m.length ? "missing: " + m.join(", ") : "all numbers filled");
});
