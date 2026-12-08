// Progress-update deck (lean: one question or one point per slide, with its evidence).
// Run from slides/build:  node build_deck.js
const path = require("path");
const fs = require("fs");
const pptxgen = require("pptxgenjs");
const { applyTheme } = require("./apply_theme.js");

const D = JSON.parse(fs.readFileSync(path.join(__dirname, "chart_data.json"), "utf8"));
const FIG = path.join(__dirname, "..", "..", "figures");
const OUT = path.join(__dirname, "..", process.env.DECK_NAME || "Progress_Update.pptx");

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
// 2. Problem
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Why" });
s.addText("Problem", { placeholder: "title" });
T(s, [
  { text: "Exchanges check each incoming deposit against lists of known illicit wallets and must decide within seconds whether to accept it, freeze it or report it. Laundered funds usually pass through new intermediate wallets first, so the depositing address is rarely on a list. ", options: {} },
  { text: "A list cannot freeze a wallet on Ethereum; it only tells exchanges which deposits to refuse.", options: { bold: true, color: C.text1 } },
], { x: 0.5, y: 1.05, w: 9.0, h: 1.0, fontSize: 14, color: C.text2, valign: "top" });
const chain = [["Listed wallet", "FBI / OFAC / scam list", C.accent3, "List match: yes"], ["Hop 1", "new wallet", C.accent1, "List match: no"],
  ["Hop 2", "new wallet", C.accent2, "List match: no"], ["Exchange deposit", "accept, freeze or report", C.text1, "Decision point"]];
chain.forEach(([h, sub, col, verdict], i) => {
  const x = 0.75 + i * 2.25, y = 2.3;
  s.addShape(pres.shapes.OVAL, { x: x + 0.5, y, w: 0.75, h: 0.75, fill: { color: col }, line: { type: "none" }, objectName: `chain ${h}` });
  T(s, h, { x: x - 0.2, y: y + 0.88, w: 2.15, h: 0.32, fontSize: 15, bold: true, align: "center" });
  T(s, sub, { x: x - 0.2, y: y + 1.2, w: 2.15, h: 0.3, fontSize: 12, color: C.text2, align: "center" });
  T(s, verdict, { x: x - 0.2, y: y + 1.55, w: 2.15, h: 0.3, fontSize: 12, bold: true, align: "center", color: C.text2 });
  if (i < chain.length - 1) arrow(s, x + 1.33, y + 0.38, x + 2.67, y + 0.38);
});
T(s, "Goal: score each incoming transfer by its hop distance and flow strength to known illicit wallets, and give analysts a ranked queue with an explanation per alert.",
  { x: 0.5, y: 4.4, w: 9.0, h: 0.55, fontSize: 14 });
s.addNotes("Users: AML and sanctions teams at exchanges, custodians and payment processors. Exact-match screening has low recall for funds one or two hops from a listed wallet; flagging every counterparty has low precision and freezes legitimate customers.");

// =====================================================================================
// 3. Motivation (paragraph + timeline)
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Why" });
s.addText("Motivation: the Bybit hack", { placeholder: "title" });
T(s, [
  { text: "On 21 February 2025, attackers attributed to North Korea's Lazarus Group took about $1.5B in ETH and staked ETH from the exchange Bybit. Five days later ", options: {} },
  { text: "the FBI published 51 Ethereum addresses", options: { hyperlink: { url: "https://www.ic3.gov/psa/2025/psa250226", tooltip: "FBI IC3 public service announcement I-022625-PSA" } } },
  { text: " and asked exchanges to block transactions with them. ", options: {} },
  { text: "By then the funds were already spreading. In our data, the stolen funds reached 7,161 further wallets within two hops over the next ten days, and none of those wallets appears on the FBI, OFAC or ScamSniffer lists. ", options: {} },
  { text: "A screen that matches only listed addresses would not have flagged any of them.", options: { bold: true } },
], { x: 0.5, y: 1.1, w: 9.0, h: 1.95, fontSize: 15, color: C.text1, valign: "top", paraSpaceAfter: 6 });
// timeline
const TL = [["Feb 21", "Exploit: 401k ETH plus staked ETH leave Bybit"], ["Feb 26", "FBI publishes 51 laundering addresses"],
  ["Mar 3", "Last payouts from FBI-listed wallets in our data"], ["Mar 10", "End of analysis window"]];
const tlY = 3.75, tlX0 = 0.6, tlX1 = 9.4;
s.addShape(pres.shapes.LINE, { x: tlX0, y: tlY, w: tlX1 - tlX0, h: 0, line: { color: HEX.muted, width: 1.25 } });
TL.forEach(([d, e], i) => {
  const x = tlX0 + i * (tlX1 - tlX0) / (TL.length - 1);
  s.addShape(pres.shapes.OVAL, { x: x - 0.09, y: tlY - 0.09, w: 0.18, h: 0.18, fill: { color: i === 0 ? C.accent3 : C.accent2 }, line: { type: "none" } });
  const w = 2.0, lx = Math.min(Math.max(x - w / 2, 0.5), 9.5 - w);
  T(s, d, { x: lx, y: tlY - 0.5, w, h: 0.3, fontSize: 13, bold: true, align: i === 0 ? "left" : i === TL.length - 1 ? "right" : "center" });
  T(s, e, { x: lx, y: tlY + 0.2, w, h: 0.6, fontSize: 11.5, color: C.text2, valign: "top", align: i === 0 ? "left" : i === TL.length - 1 ? "right" : "center" });
});
s.addNotes("The exploit transaction at 14:16 UTC moved 401,347 ETH, 90,376 stETH, 15,000 cmETH and 8,000 mETH to the exploiter. The hop-1 wallets outside the lists received about 628k ETH-equivalent.");

// =====================================================================================
// 4. Data model: architecture from sources to live feed, stores labelled with grain and key
pres.addSection({ title: "Data" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
s.addText("Data model and architecture", { placeholder: "title" });
const BW = 1.3, BH = 0.8;
const node = (x, y, head, sub, built, o = {}) => {
  const dark = o.dark, w = o.w || BW;
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h: BH, rectRadius: 0.06, objectName: `arch ${head}`,
    fill: { color: dark ? C.text1 : (o.src ? C.background2 : C.background1) },
    line: dark ? { type: "none" } : { color: o.src ? HEX.card : HEX.teal, width: 1.25, dashType: built ? "solid" : "dash" } });
  T(s, head, { x: x + 0.06, y: y + 0.04, w: w - 0.12, h: 0.4, fontSize: 11, bold: true, align: "center", valign: "middle",
    color: dark ? C.background1 : C.text1 });
  T(s, sub, { x: x + 0.06, y: y + 0.46, w: w - 0.12, h: 0.3, fontSize: 9.5, align: "center", valign: "top",
    color: dark ? C.accent5 : C.text2 });
};
const cap = (x, y, w, lines) => T(s, lines.map((l, i) => ({ text: l, options: i < lines.length - 1 ? { breakLine: true } : {} })),
  { x, y, w, h: 0.45, fontSize: 9.5, color: C.text2, valign: "top" });
const LX = [0.5, 2.03, 3.56, 5.09, 6.62, 8.15];
const yL = 1.15, yB = 2.95;
T(s, "Live", { x: 0.5, y: yL - 0.3, w: 2, h: 0.25, fontSize: 11, bold: true, color: C.accent2 });
T(s, "Batch", { x: 0.5, y: 2.17, w: 2, h: 0.25, fontSize: 11, bold: true, color: C.accent2 });
// live lane
node(LX[0], yL, "Alchemy", "live Ethereum blocks", true, { src: true });
node(LX[1], yL, "Google Cloud Run", "receives each block", false);
node(LX[2], yL, "Apache Kafka", "queues transfers", true);
node(LX[3], yL, "Apache Spark", "matches to watchlist", true);
node(LX[4], yL, "MongoDB Atlas", "stores alerts", false);
node(LX[5], yL, "Live feed", "Streamlit dashboard", false, { dark: true, w: 1.35 });
for (let i = 0; i < 5; i++) arrow(s, LX[i] + BW + 0.02, yL + BH / 2, LX[i + 1] - 0.02, yL + BH / 2);
cap(LX[2], yL + BH + 0.05, 1.45, ["1 message per transfer", "key: transaction ID"]);
cap(LX[4], yL + BH + 0.05, 1.2, ["1 record per alert", "key: transfer + wallet"]);
// batch lane
node(LX[0], yB - 0.45, "Label lists", "FBI, OFAC, ScamSniffer", true, { src: true });
node(LX[0], yB + 0.45, "Ethereum history", "Google public dataset", true, { src: true });
node(LX[1], yB, "Google BigQuery", "traces 2 hops out", true);
node(LX[2], yB, "Google Cloud Storage", "Parquet files", true);
node(LX[3], yB, "Neo4j", "graph + risk scores", false);
node(LX[4], yB, "Anthropic Claude", "explains each alert", false);
arrow(s, LX[0] + BW + 0.02, yB - 0.05, LX[1] - 0.02, yB + 0.25);
arrow(s, LX[0] + BW + 0.02, yB + 0.85, LX[1] - 0.02, yB + 0.55);
arrow(s, LX[1] + BW + 0.02, yB + BH / 2, LX[2] - 0.02, yB + BH / 2);
arrow(s, LX[2] + BW + 0.02, yB + BH / 2, LX[3] - 0.02, yB + BH / 2);
arrow(s, LX[3] + BW / 2, yB - 0.02, LX[3] + BW / 2, yL + BH + 0.02);     // Neo4j -> Spark (watchlist)
T(s, "watchlist", { x: LX[3] + BW / 2 + 0.07, y: 2.3, w: 0.9, h: 0.22, fontSize: 9.5, bold: true, color: C.text2 });
arrow(s, LX[4] + 1.24, yL + BH + 0.02, LX[4] + 1.24, yB - 0.02);         // MongoDB -> Claude
arrow(s, LX[4] + BW + 0.02, yB + BH / 2, LX[5] + 0.65, yL + BH + 0.02);  // Claude -> Live feed
cap(LX[1], yB + BH + 0.05, 1.45, ["labels: 1 row per wallet", "transfers: 1 row each"]);
cap(LX[2], yB + BH + 0.05, 1.45, ["watchlist: 1 row per wallet", "key: wallet address"]);
cap(LX[3], yB + BH + 0.05, 1.45, ["node = one wallet", "link = money sent"]);
// legend + join key
T(s, "All stores link on the wallet address.", { x: 0.5, y: 4.55, w: 4.2, h: 0.3, fontSize: 12, bold: true });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 4.9, y: 4.6, w: 0.35, h: 0.2, fill: { color: C.background2 }, line: { type: "none" }, rectRadius: 0.03 });
T(s, "data source", { x: 5.3, y: 4.57, w: 1.1, h: 0.25, fontSize: 10.5, color: C.text2 });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 6.45, y: 4.6, w: 0.35, h: 0.2, fill: { color: C.background1 }, line: { color: HEX.teal, width: 1.25 }, rectRadius: 0.03 });
T(s, "built and run", { x: 6.85, y: 4.57, w: 1.1, h: 0.25, fontSize: 10.5, color: C.text2 });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 8.0, y: 4.6, w: 0.35, h: 0.2, fill: { color: C.background1 }, line: { color: HEX.teal, width: 1.25, dashType: "dash" }, rectRadius: 0.03 });
T(s, "planned", { x: 8.4, y: 4.57, w: 1.0, h: 0.25, fontSize: 10.5, color: C.text2 });
s.addNotes("History path: label lists and Google's public Ethereum dataset feed BigQuery, where the two-hop expansion runs. Results are saved as Parquet files on Google Cloud Storage and loaded into Neo4j, which scores wallets (PageRank) and produces the watchlist. Live path: Alchemy, a blockchain data provider, pushes each new block to a small listener on Google Cloud Run, which puts every transfer on an Apache Kafka queue. Apache Spark matches each transfer against the watchlist and writes alerts to MongoDB Atlas. Claude reads the alerts and writes an explanation for each. The Streamlit live feed is the final product. Kafka and Spark ran locally on replayed data; NetworkX currently stands in for Neo4j. Known gap: the transfer key will add the trace / log index to make it unique.");

// =====================================================================================
// 5. EDA: network structure
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
s.addText("EDA: network structure", { placeholder: "title" });
T(s, [
  { text: "All 22.6M Ethereum transactions, 21 Feb – 10 Mar 2025.", options: { bold: true, breakLine: true } },
  { text: "73% of 4.6M sending addresses paid exactly one receiver in the window.", options: { bullet: true, breakLine: true } },
  { text: "579 addresses had 1,000 or more distinct senders: token contracts, routers and exchange wallets.", options: { bullet: true, breakLine: true } },
  { text: "The busiest address, the USDT token contract, received from 802k distinct senders.", options: { bullet: true, breakLine: true } },
  { text: "Consequence for the design", options: { bold: true, breakLine: true } },
  { text: "Hop expansion stops at wallets with more than 500 receivers and at contracts.", options: { bullet: true } },
], { x: 0.5, y: 1.15, w: 3.6, h: 3.4, fontSize: 13.5, color: C.text1, valign: "top", paraSpaceAfter: 6 });
s.addImage({ path: path.join(FIG, "degree_ccdf.png"), x: 4.3, y: 1.15, w: 5.2, h: 3.25,
  altText: "Log-log chart: share of addresses with degree at least k, for in- and out-degree. Both decline steadily; the tail reaches 800k counterparties." });
s.addNotes("Without pruning, two hops through a single hub reaches a large share of all active addresses.");

// =====================================================================================
// 6. EDA: data quality
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Data" });
s.addText("EDA: data quality", { placeholder: "title" });
const dq = [["Zero-value transactions", "53% of transactions move no ETH (approvals, contract calls).", "Keep value-bearing transfers only."],
  ["Spam tokens", "64% of token transfers involve one of 48,385 unknown tokens; spam tokens can fake transfers from any wallet.", "Follow native ETH plus 8 tokens: WETH, USDT, USDC, DAI, stETH, wstETH, mETH, cmETH."],
  ["Internal transfers", "The 401,347 ETH theft was moved by a smart contract, so it is missing from the standard transactions table.", "Read the internal-transfer records (traces), which include contract-made transfers."]];
dq.forEach(([h, obs, act], i) => {
  const x = 0.5 + i * 3.08;
  card(s, x, 1.15, 2.85, 3.5, `quality ${i + 1}`);
  T(s, h, { x: x + 0.2, y: 1.32, w: 2.45, h: 0.35, fontSize: 15, bold: true, color: C.accent2 });
  T(s, "Observation", { x: x + 0.2, y: 1.78, w: 2.45, h: 0.25, fontSize: 11, bold: true, color: C.text2 });
  T(s, obs, { x: x + 0.2, y: 2.03, w: 2.45, h: 1.2, fontSize: 13, valign: "top" });
  T(s, "Handling", { x: x + 0.2, y: 3.3, w: 2.45, h: 0.25, fontSize: 11, bold: true, color: C.text2 });
  T(s, act, { x: x + 0.2, y: 3.55, w: 2.45, h: 1.0, fontSize: 13, valign: "top" });
});
s.addNotes("1.7% of transactions failed and are excluded. The exploiter address received about a dozen unrelated spam tokens within hours of the exploit, which illustrates why token flows are whitelisted.");

// =====================================================================================
// 7. Pipeline status
pres.addSection({ title: "Executed" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Pipeline status", { placeholder: "title" });
T(s, "The batch path runs end to end, from public labels to a scored watchlist of 7,671 wallets (BigQuery: 127 GB, 12% of the free tier). The stream path runs locally on replayed data.",
  { x: 0.5, y: 1.05, w: 9.0, h: 0.55, fontSize: 14, color: C.text2 });
const steps = [["Labels", "2,705 seed addresses"], ["BigQuery", "wallets 1–2 hops away, 18 days"],
  ["Parquet", "12,943 transfers kept"], ["DuckDB", "EDA and independent recount"], ["NetworkX", "risk scores (PageRank)"], ["Watchlist", "7,671 scored wallets"]];
steps.forEach(([h, sub], i) => {
  const x = 0.5 + i * 1.53, y = 1.75;
  card(s, x, y, 1.35, 1.2, `step ${h}`, "E3F1F3");
  T(s, h, { x: x + 0.1, y: y + 0.14, w: 1.15, h: 0.32, fontSize: 14, bold: true });
  T(s, sub, { x: x + 0.1, y: y + 0.5, w: 1.15, h: 0.62, fontSize: 11, color: C.text2, valign: "top" });
  if (i < steps.length - 1) arrow(s, x + 1.36, y + 0.6, x + 1.52, y + 0.6);
});
const sRow = [["Replay", "synthetic transfers"], ["Kafka", "message queue, on laptop"], ["Spark", "matches to watchlist"], ["Alerts", "median 1.15 s"]];
sRow.forEach(([h, sub], i) => {
  const x = 0.5 + i * 1.53, y = 3.2;
  card(s, x, y, 1.35, 0.85, `stream ${h}`, "E3F1F3");
  T(s, h, { x: x + 0.1, y: y + 0.08, w: 1.15, h: 0.3, fontSize: 13, bold: true });
  T(s, sub, { x: x + 0.1, y: y + 0.4, w: 1.15, h: 0.42, fontSize: 10.5, color: C.text2, valign: "top" });
  if (i < sRow.length - 1) arrow(s, x + 1.36, y + 0.42, x + 1.52, y + 0.42);
});
T(s, "Stream path, tested locally: alert counts matched expected in 3 of 3 runs; about 13.5k transfers/s.", { x: 6.7, y: 3.25, w: 2.8, h: 0.8, fontSize: 12, color: C.text2, valign: "middle" });
T(s, "Planned", { x: 0.5, y: 4.1, w: 2, h: 0.3, fontSize: 13, bold: true, color: C.accent4 });
["Live blocks (Alchemy)", "Neo4j graph", "MongoDB alerts", "Claude explanations", "Live feed"].forEach((h, i) => {
  const x = 0.5 + i * 1.84;
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y: 4.38, w: 1.68, h: 0.42, fill: { color: C.background1 },
    line: { color: HEX.muted, width: 1, dashType: "dash" }, rectRadius: 0.06, objectName: `planned ${h}` });
  T(s, h, { x: x + 0.08, y: 4.38, w: 1.52, h: 0.42, fontSize: 12, color: C.text2, align: "center", valign: "middle" });
});
s.addNotes("Every BigQuery query is dry-run first and capped by bytes billed. The stream test used synthetic transfers on a laptop (Docker); alerts are not yet saved to MongoDB. NetworkX stands in for Neo4j until Aura is provisioned.");

// =====================================================================================
// 8. Validation
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Validation: ask it twice", { placeholder: "title" });
T(s, "Question: how many distinct wallets lie within two hops of the 52 Bybit seed wallets, 21 Feb – 10 Mar 2025?",
  { x: 0.5, y: 1.05, w: 9.0, h: 0.4, fontSize: 14, color: C.text2 });
card(s, 0.5, 1.7, 4.35, 2.4, "bigquery");
card(s, 5.15, 1.7, 4.35, 2.4, "duckdb");
[["BigQuery", "SQL, one hop at a time", 0.5], ["DuckDB", "different algorithm: follows every money path", 5.15]].forEach(([e, how, x]) => {
  T(s, "7,161", { x: x + 0.3, y: 1.9, w: 3.8, h: 0.95, fontFace: "Arial", fontSize: 50, bold: true });
  T(s, e, { x: x + 0.3, y: 2.9, w: 3.8, h: 0.35, fontSize: 16, bold: true, color: C.accent2 });
  T(s, how, { x: x + 0.3, y: 3.25, w: 3.8, h: 0.35, fontSize: 13, color: C.text2 });
});
T(s, "Both methods: 2,372 wallets at hop 1 and 4,789 at hop 2, with the same time-ordering and pruning rules. A Neo4j Cypher count is planned as a third method.",
  { x: 0.5, y: 4.3, w: 9.0, h: 0.5, fontSize: 13 });
s.addNotes("Both use the same extracted edges but different traversal logic. The DuckDB query ignores the stored hop labels.");

// =====================================================================================
// 9. Result 1: spread over time
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Result 1: spread over time", { placeholder: "title" });
s.addChart(pres.charts.LINE, [
  { name: "Hop 1", labels: D.fan.labels, values: D.fan.hop1 },
  { name: "Hop 2", labels: D.fan.labels, values: D.fan.hop2 },
], Object.assign(chartBase(), {
  x: 0.4, y: 1.05, w: 5.9, h: 3.75, title: "Wallets reached (cumulative)",
  chartColors: [HEX.gold, HEX.tealData], lineSize: 2, lineDataSymbol: "none",
  showLegend: true, legendPos: "t", legendFontFace: "+mn-lt", legendFontSize: 11, legendColor: HEX.slate,
  catAxisLabelFrequency: 4, valAxisLabelFormatCode: "#,##0", catAxisTitle: "Days since exploit", showCatAxisTitle: true,
}));
T(s, "Hop 2: 4,789", { x: 4.85, y: 1.95, w: 1.35, h: 0.25, fontSize: 11, bold: true });
T(s, "Hop 1: 2,372", { x: 4.85, y: 2.95, w: 1.35, h: 0.25, fontSize: 11, bold: true });
T(s, [
  { text: "79 wallets (1.1%) received funds in the first 24 hours; the rest arrived over days 1–10.", options: { bullet: true, breakLine: true } },
  { text: "The 51 FBI-listed wallets made outgoing transfers on each of 11 consecutive days (21 Feb – 3 Mar), 29 to 753 per day.", options: { bullet: true, breakLine: true } },
  { text: "Implication: a one-time expansion 24 hours after the exploit would contain 1.1% of these wallets; the watchlist needs refreshing during an incident.", options: { bullet: true } },
], { x: 6.55, y: 1.2, w: 2.95, h: 3.6, fontSize: 13, valign: "top", paraSpaceAfter: 8 });
s.addNotes("On day 0 the exploiter moved about 503k ETH-equivalent to 42 FBI-listed wallets, which then released funds gradually.");

// =====================================================================================
// 10. Result 2: holding time
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Result 2: holding time at hop 1", { placeholder: "title" });
s.addChart(pres.charts.BAR, [{ name: "Hop-1 wallets", labels: D.dwell.labels, values: D.dwell.n }], Object.assign(chartBase(), {
  x: 0.4, y: 1.05, w: 5.9, h: 3.75, barDir: "col", title: "Minutes from first receipt to first onward transfer (n = 2,368)",
  chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 35, showValue: true, dataLabelPosition: "outEnd",
  valAxisHidden: true, valGridLine: { style: "none" },
}));
T(s, [
  { text: "Median holding time: 4.8 minutes; 90th percentile: 30 minutes.", options: { bullet: true, breakLine: true } },
  { text: "92% of wallets sent on 95–105% of the amount received; none sent on less than 95%.", options: { bullet: true, breakLine: true } },
  { text: "Smart contracts at hop 1 sent out about 3× what they received, mixing in unrelated money.", options: { bullet: true, breakLine: true } },
  { text: "Implication: short holding time with out/in near 1 is a candidate streaming feature for wallets not yet on any list.", options: { bullet: true } },
], { x: 6.55, y: 1.2, w: 2.95, h: 3.6, fontSize: 13, valign: "top", paraSpaceAfter: 8 });
s.addNotes("Population: ordinary user wallets (EOAs) that received Bybit-lineage funds directly from a seed.");

// =====================================================================================
// 11. Result 3: concentration of risk
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Executed" });
s.addText("Result 3: concentration of risk", { placeholder: "title" });
s.addChart(pres.charts.BAR, [{ name: "Share of propagated risk", labels: ["Top 10", "Top 50", "Top 100", "Top 500"],
  values: [14.0, 24.8, 30.6, 48.5] }], Object.assign(chartBase(), {
  x: 0.4, y: 1.05, w: 5.9, h: 3.75, barDir: "col", title: "Share of propagated risk held by top-ranked wallets (%)",
  chartColors: [HEX.tealData], showLegend: false, barGapWidthPct: 55, showValue: true, dataLabelPosition: "outEnd",
  dataLabelFormatCode: "0.0\"%\"", valAxisHidden: true, valGridLine: { style: "none" }, valAxisMaxVal: 60,
}));
T(s, [
  { text: "The top 500 wallets (7% of 7,671 scored) hold 48.5% of propagated risk.", options: { bullet: true, breakLine: true } },
  { text: "Top-ranked wallets are user wallets that pass on what they receive, e.g. 10,000 ETH in and 10,000 ETH out to one receiver.", options: { bullet: true, breakLine: true } },
  { text: "Method: risk spreads outward from listed wallets along transfers, in proportion to the amount sent (PageRank).", options: { bullet: true } },
], { x: 6.55, y: 1.2, w: 2.95, h: 3.6, fontSize: 13, valign: "top", paraSpaceAfter: 8 });
s.addNotes("Equal restart weights ranked endpoints of small 2-ETH scam seeds above Bybit wallets, so restart mass is value-weighted. Scores are not yet validated against held-out labels.");

// =====================================================================================
// 12. Next steps
pres.addSection({ title: "Next" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Next" });
s.addText("Next steps", { placeholder: "title" });
const plan = [
  ["Live pipeline", "Connect live Ethereum blocks (Alchemy) and save alerts to MongoDB; replay the Bybit transfers through the tested Kafka → Spark path."],
  ["Tracing gaps", "Follow funds through token swaps; label exits such as bridges and exchanges; score partly tainted wallets by their tainted share."],
  ["Explanation and validation", "Claude reads each alert from MongoDB and explains it; check its numbers, compare with held-out labels, hand-check 30 alerts."],
  ["Graph and live feed", "Load the wallet graph into Neo4j (third independent count); publish the Streamlit live feed on Google Cloud Run."],
];
plan.forEach(([h, b], i) => {
  const y = 1.2 + i * 0.85;
  s.addShape(pres.shapes.OVAL, { x: 0.5, y: y + 0.06, w: 0.5, h: 0.5, fill: { color: C.accent2 }, line: { type: "none" } });
  T(s, String(i + 1), { x: 0.5, y: y + 0.06, w: 0.5, h: 0.5, fontSize: 15, bold: true, color: C.background1, align: "center", valign: "middle" });
  T(s, h, { x: 1.2, y: y + 0.06, w: 2.6, h: 0.5, fontSize: 15, bold: true, valign: "middle" });
  T(s, b, { x: 3.85, y, w: 5.65, h: 0.62, fontSize: 13, color: C.text2, valign: "middle" });
});
s.addNotes("Accounts needed: Alchemy, MongoDB Atlas, Neo4j Aura (free tiers). Open issues covered by these steps: no live alerts yet; the trail stops at contracts; exits unlabelled; taint is all-or-nothing; scores unvalidated; USD values use a fixed ETH price.");

// ---------- write ----------
(async () => {
  await pres.writeFile({ fileName: OUT });
  await applyTheme(OUT, THEME);
  console.log("wrote", OUT);
})();
