// Architecture diagram for README and deck. Writes docs/architecture.svg.
// PNG: run render_architecture.ps1 (headless Edge, 2x) or `node make_architecture.js --png`.
// Run from anywhere:  node slides/build/make_architecture.js --png
const fs = require("fs");
const path = require("path");
const { execFileSync } = require("child_process");

const ROOT = path.join(__dirname, "..", "..");
const OUT_SVG = path.join(ROOT, "docs", "architecture.svg");
const OUT_PNG = path.join(ROOT, "docs", "architecture.png");
const W = 1000, H = 520;

const COL = { navy: "#0F1B2D", slate: "#3A4A5E", muted: "#5B6B80", teal: "#1F7A8C", line: "#9FB3C8",
  card: "#EEF2F6", gold: "#E4A11B", red: "#C2412D" };
const BANDS = [
  { x: 4, w: 178, name: "Sources", sub: "", fill: "#FFFFFF", ink: COL.slate },
  { x: 188, w: 186, name: "Bronze", sub: "raw, append-only", fill: "#F5E8DB", ink: "#8A5A2B" },
  { x: 380, w: 196, name: "Silver", sub: "clean, conformed", fill: "#EDF0F4", ink: "#4A5A6E" },
  { x: 582, w: 196, name: "Gold", sub: "scored, analysis-ready", fill: "#FBF2D9", ink: "#8A6100" },
  { x: 784, w: 212, name: "Serve and explain", sub: "", fill: "#FFFFFF", ink: COL.slate },
];
const esc = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const wrap = (text, px, maxW, bold) => {      // crude Arial width model
  const words = String(text).split(" "), lines = []; let cur = "";
  for (const w of words) {
    const t = cur ? cur + " " + w : w;
    if (t.length * px * (bold ? 0.55 : 0.53) > maxW && cur) { lines.push(cur); cur = w; } else cur = t;
  }
  if (cur) lines.push(cur);
  return lines;
};

const parts = [];
// bands
BANDS.forEach((b) => {
  parts.push(`<rect x="${b.x}" y="26" width="${b.w}" height="470" rx="8" fill="${b.fill}" ${b.fill === "#FFFFFF" ? `stroke="${COL.card}" stroke-width="1.5"` : ""}/>`);
  parts.push(`<text x="${b.x + 10}" y="17" font-size="14" font-weight="700" fill="${b.ink}">${esc(b.name)}` +
    (b.sub ? `<tspan font-weight="400" font-size="12" fill="${COL.muted}">  ${esc(b.sub)}</tspan>` : "") + `</text>`);
});
// batch / stream divider
parts.push(`<line x1="8" y1="282" x2="992" y2="282" stroke="${COL.line}" stroke-width="1" stroke-dasharray="4 4"/>`);
parts.push(`<text x="12" y="276" font-size="11" font-weight="700" fill="${COL.muted}" letter-spacing="1">BATCH</text>`);
parts.push(`<text x="12" y="298" font-size="11" font-weight="700" fill="${COL.teal}" letter-spacing="1">STREAM</text>`);

// boxes: head (bold), job (one-job label), detail lines (muted)
const box = (id, x, y, w, h, head, job, detail = [], o = {}) => {
  const fill = o.src ? COL.card : "#FFFFFF";
  const stroke = o.src ? "none" : (o.stream ? COL.teal : COL.line);
  parts.push(`<g id="${id}"><rect x="${x}" y="${y}" width="${w}" height="${h}" rx="6" fill="${fill}" stroke="${stroke}" stroke-width="1.4"/>`);
  let ty = y + 19;
  parts.push(`<text x="${x + 8}" y="${ty}" font-size="14.5" font-weight="700" fill="${COL.navy}">${esc(head)}</text>`);
  wrap(job, 12.5, w - 16, true).forEach((l) => { ty += 16; parts.push(`<text x="${x + 8}" y="${ty}" font-size="12.5" fill="${COL.teal}" font-weight="700">${esc(l)}</text>`); });
  detail.forEach((d) => wrap(d, 11.5, w - 16).forEach((l) => { ty += 14.5; parts.push(`<text x="${x + 8}" y="${ty}" font-size="11.5" fill="${COL.muted}">${esc(l)}</text>`); }));
  if (ty + 8 > y + h) console.warn(`box ${id}: content ${Math.round(ty + 8 - y)}px > height ${h}px`);
  parts.push(`</g>`);
  return { x, y, w, h, cx: x + w / 2, cy: y + h / 2, r: x + w, b: y + h };
};
const S = 12, SW = 164, B = 196, BW = 170, SV = 392, GV = 594, MW = 172, V = 794, VW = 184;

const bq = box("bigquery", S, 34, SW, 76, "BigQuery", "Scan history in place", ["crypto_ethereum", "Jan to Mar 2025"], { src: true });
const lab = box("labels", S, 118, SW, 76, "Label lists", "Seed and exit labels", ["FBI, OFAC, ScamSniffer, incidents"], { src: true });
const cg = box("prices", S, 202, SW, 62, "Binance prices", "Daily ETH close in USD", [], { src: true });
const al = box("alchemy", S, 310, SW, 76, "Public node", "Live Ethereum blocks", ["WebSocket newHeads", "7,200 blocks a day"], { src: true });

const gcs = box("gcs_bronze", B, 34, BW, 224, "Cloud Storage", "Keep raw files",
  ["bronze/eth_value_edges/ month=2025-01..03", "bronze/contracts/", "bronze/labels/", "bronze/prices/", "Parquet, one export per month"]);
const lis = box("listener", B, 300, BW, 58, "Listener (laptop)", "Blocks to transfers", [], { stream: true });
const rp = box("redpanda", B, 366, BW, 70, "Redpanda (Kafka)", "Buffer live and replay", ["eth.transfers, .replay"], { stream: true });
const arc = box("archive", B, 444, BW, 46, "Stream archive", "Parquet, every message", [], { stream: true });

const sil = box("spark_silver", SV, 34, MW, 166, "Spark on Dataproc", "Clean and conform",
  ["dedupe on edge_id, drop dust", "add ETH-eq and USD", "tag contracts, date labels", "silver/transfers, addresses, labels, prices_daily"]);
const gld = box("spark_gold", GV, 34, MW, 166, "Spark on Dataproc", "Expand hops, build features",
  ["hops 1-3, hubs and contracts terminal", "gold/hop_edges", "gold/wallet_features", "gold/watchlist, gold/alerts"]);
const ss = box("spark_stream", GV, 330, MW, 96, "Spark Streaming", "Score live transfers",
  ["local Docker", "watchlist join", "pass-through join"], { stream: true });

const neo = box("neo4j", V, 34, VW, 58, "Neo4j Aura", "Graph, PageRank, paths", []);
const atl = box("atlas", V, 100, VW, 76, "MongoDB Atlas", "Serve alerts and profiles", ["Atlas Search, MQL"]);
const duck = box("duckdb", V, 184, VW, 58, "DuckDB", "Backtest on gold Parquet", []);
const oll = box("ollama", V, 300, VW, 76, "Ollama + MongoDB MCP", "Explain each alert", ["qwen2.5:3b, local, read-only"], { stream: true });
const st = box("streamlit", V, 400, VW, 76, "Streamlit (local)", "Show alerts and results", ["reads Atlas, Neo4j, Parquet"], { stream: true });

// arrows
const defs = `<defs>
<marker id="ab" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="${COL.slate}"/></marker>
<marker id="at" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="${COL.teal}"/></marker>
</defs>`;
const path_ = (pts, stream, label, lx, ly, o = {}) => {
  const d = pts.map((p, i) => (i ? "L" : "M") + p[0] + "," + p[1]).join(" ");
  parts.push(`<path d="${d}" fill="none" stroke="${stream ? COL.teal : COL.slate}" stroke-width="1.6" marker-end="url(#${stream ? "at" : "ab"})"${o.both ? ` marker-start="url(#${stream ? "at" : "ab"})"` : ""}/>`);
  if (label) parts.push(`<text x="${lx}" y="${ly}" font-size="11" font-weight="700" fill="${stream ? COL.teal : COL.slate}" text-anchor="${o.anchor || "middle"}">${esc(label)}</text>`);
};
path_([[bq.r, bq.cy], [gcs.x - 2, bq.cy]], false);
path_([[lab.r, lab.cy], [gcs.x - 2, lab.cy]], false);
path_([[cg.r, cg.cy], [gcs.x - 2, cg.cy]], false);
path_([[gcs.r, 117], [sil.x - 2, 117]], false, "read", (gcs.r + sil.x) / 2, 111);
path_([[sil.r, 117], [gld.x - 2, 117]], false);
path_([[gld.r, neo.cy], [neo.x - 2, neo.cy]], false);
path_([[gld.r, 138], [778, 138], [778, atl.cy], [atl.x - 2, atl.cy]], false);
path_([[gld.r, 180], [770, 180], [770, duck.cy], [duck.x - 2, duck.cy]], false);
path_([[gld.cx, gld.b], [gld.cx, ss.y - 2]], false, "watchlist", gld.cx + 8, 262, { anchor: "start" });
// stream
path_([[al.r, lis.cy], [lis.x - 2, lis.cy]], true);
path_([[lis.cx, lis.b], [lis.cx, rp.y - 2]], true);
path_([[rp.r, 395], [ss.x - 2, 395]], true, "eth.transfers", (rp.r + ss.x) / 2, 389);
path_([[ss.r, 360], [786, 360], [786, 160], [atl.x - 2, 160]], true, "alerts", 782, 300, { anchor: "end" });
path_([[ss.cx, ss.b], [ss.cx, 467], [arc.r + 2, 467]], true, "archive", (arc.r + ss.cx) / 2, 461);
path_([[atl.r, 125], [990, 125], [990, 330], [oll.r + 2, 330]], true, "MCP", 984, 276, { anchor: "end", both: true });
path_([[oll.cx, oll.b], [oll.cx, st.y - 2]], true, "ask()", oll.cx + 8, 393, { anchor: "start" });
// footer
parts.push(`<text x="8" y="514" font-size="11.5" fill="${COL.muted}">Batch on Google Cloud us-central1, Dataproc ftm-spark (12 vCPU). Stream and serving run in Docker on the laptop. Dark arrows: batch. Teal: stream and serving.</text>`);

const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" font-family="Arial, Helvetica, sans-serif">
<title>Follow the Money architecture: BigQuery to GCS bronze, Spark on Dataproc to silver and gold, Neo4j Aura, MongoDB Atlas and DuckDB; a public node to a local listener, Redpanda, Spark Structured Streaming, MongoDB alerts and a Parquet archive in Docker; Ollama over the MongoDB MCP server; Streamlit.</title>
<rect width="${W}" height="${H}" fill="#FFFFFF"/>
${defs}
${parts.join("\n")}
</svg>\n`;
fs.writeFileSync(OUT_SVG, svg);
console.log("wrote", OUT_SVG);

if (process.argv.includes("--png")) {
  const edgeCandidates = ["C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe", "C:/Program Files/Google/Chrome/Application/chrome.exe"];
  const exe = edgeCandidates.find((p) => fs.existsSync(p));
  if (!exe) { console.log("no Edge/Chrome found; PNG skipped"); process.exit(0); }
  const tmp = path.join(require("os").tmpdir(), "ftm_arch.html"), tmpPng = path.join(require("os").tmpdir(), "ftm_arch.png");
  fs.writeFileSync(tmp, `<!doctype html><html><body style="margin:0;overflow:hidden;background:#fff">${svg}</body></html>`);
  if (fs.existsSync(tmpPng)) fs.unlinkSync(tmpPng);
  execFileSync(exe, ["--headless=new", "--disable-gpu", "--user-data-dir=" + path.join(require("os").tmpdir(), "ftm_edge_profile"), "--hide-scrollbars", `--window-size=${W},${H}`,
    "--force-device-scale-factor=2", `--screenshot=${tmpPng}`, "file:///" + tmp.replace(/\\/g, "/")], { stdio: "ignore" });
  // the Edge launcher can return before the screenshot lands: wait up to 30 s
  const t0 = Date.now();
  while (!fs.existsSync(tmpPng) && Date.now() - t0 < 30000) execFileSync(process.execPath, ["-e", "setTimeout(()=>{},500)"]);
  if (!fs.existsSync(tmpPng)) { console.log("screenshot did not appear; PNG skipped"); process.exit(1); }
  execFileSync(process.execPath, ["-e", "setTimeout(()=>{},800)"]);
  fs.copyFileSync(tmpPng, OUT_PNG); console.log("wrote", OUT_PNG);
}
