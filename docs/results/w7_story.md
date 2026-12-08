# W7 Story results (2026-12-08)

## Rebuild in one command

```bash
node slides/build/build_final.js                       # -> slides/Final_Presentation.pptx, lists unfilled keys
```
Optional:
- `node slides/build/make_architecture.js --png` rebuilds `docs/architecture.svg` and `docs/architecture.png` (headless Edge, 2x).
- `& slides/build/render_final.ps1` (PowerShell, needs PowerPoint) writes `slides/build/render_final/Final_Presentation.pdf` and `s1.png`-`s16.png`.
- `FINAL_NUMBERS=<other.json>` and `DECK_NAME=<file.pptx>` override the input and output.

## Files written

| File | What |
|---|---|
| `docs/architecture.svg`, `docs/architecture.png` | Five bands (Sources, Bronze, Silver, Gold, Serve and explain), batch lane and stream lane, one-job label per tool. Ollama + MongoDB MCP (qwen2.5:7b, local, read-only). Generator: `slides/build/make_architecture.js` |
| `docs/data_sources.md` | Seven sources: size, dates, fields, why, access, rights, hard parts. Bronze sizes filled from `data/bronze_export_stats.csv` |
| `docs/data_model.md` | Layers with paths; 17 objects with layer, grain, key, fields; explanation schema; join keys; size caps |
| `slides/build/build_final.js` | 16-slide deck per memo Section 8, AI step adapted to Ollama. Speaker notes per slide with a timing header (slides 1-15 sum to 6:30; slide 16 holds the 5-minute demo and repo script) |
| `slides/build/final_numbers.json` | Every number on the slides and in the notes. `null` renders as a red `[[key]]` on the slide and in the notes |
| `slides/build/render_final.ps1` | PDF + PNG export through PowerPoint |
| `slides/Final_Presentation.pptx` | Built deck, current numbers |
| `README.md` | Skeleton per memo Section 10 |
| `docs/recording_script.md` | Minute-by-minute script, 0:00-11:30, with the exact commands and queries |

## Numbers filled from files (W7 did this; check before recording)

| Key | Value | Source |
|---|---|---|
| `bronze_rows` | 154.4M (154,377,978) | `data/bronze_export_stats.csv`, three monthly edge exports |
| `bronze_edges_gb` / `bronze_gb` | 35.9 / 41.7 GB | same file (`table_gb`, edges / edges + contracts) |
| `contracts_rows` | 110.0M (109,964,621) | same file |
| `bq_gb_billed_dec` | 213.4 GB | December rows of `data/bq_cost_log.csv` at time of writing. Update after later jobs |
| `prices_days`, `exits_n`, `incident_seeds`, `scamsniffer_dec` | 122; 56; "5 + 2"; 2,530 | `docs/results/w2_labels.md` |
| `q5_count` | 7,161 | `queries/results/q5_summary.json` (local `ftm-neo4j`) |
| `q10_count` | 7,161 | `queries/results/q10_graphlookup_ask_twice.json` (local `ftm-atlas`) |
| `q1_cost`, `q5_cost`, `q10_cost` | 60-79 GB billed per month; 0.09 s; 1.8 s | export stats; q5 and q10 result JSON |
| `ai_model` | qwen2.5:7b | brief; default in `src/ai/agent.py` |

Q5 and Q10 ran on local Docker stores. If the lead wants Aura and Atlas M0 runs on the slide, rerun and overwrite the two keys.

## Still null (40 keys; the build prints the list)

`fbi_hop1/2/3`, `lead_days` (W1 Q9); `phemex_recall`, `phemex_n`, `phemex_p_at_k`, `queue_day`, `naive_day`, `queue_cut_x`, `p_at_51/100/500` (Q9); `pop_sig_pct`, `sig_lift` (Q4); `q3_count` (Q3); `p50_s`, `p95_s`, `uptime_h`, `live_blocks`, `live_edges`, `replay_eps`, `alerts_atlas`, `alerts_gcs` (W4); `ai_n`, `ai_clean_pct`, `ai_wrong`, `ai_agree_pct`, `ai_kappa`, `ai_mql` (W6); `pop_tx_90d`; `q2/3/4/6/7/8/9_cost`; `repo_url`, `recording_url`.

Charts that need these values show a dashed red "pending" box until all their keys are filled: slide 10 (population base rate), slide 12 (backtest A by hop), slide 13 (queue).

## Checks done

- Rendered to PNG twice: once as is, and once with every null set to a long dummy value, to check layout at real lengths. Fixed: bronze path overflow on slide 7, pentagon boxes off the slide edge on slide 11, oversized placeholders in stat tiles (placeholders now render at 16 pt; filled values at full size), broken bullet runs, the dwell histogram rebinned from the rounded CSV (it now reads the full-precision bins in `slides/build/chart_data.json`, matching F16; the CSV is the fallback).
- Palette (gold, teal, red) passes the dataviz validator. Gold is below 3:1 contrast, so every gold mark carries a direct label.
- Wording: I grepped every line I wrote for "not ... but", "rather than", "instead", "unlike", "while", "but", "vs", "yet", "still". Remaining hits are code, Cypher keywords, "read-only" and "list-only".
- Notes run about 160 words a minute across slides 1-15 (1,040 words in 6:30).

## Changes from the memo

1. AI step: Ollama (`qwen2.5:7b`, local) over the MongoDB MCP server. No Claude API or Claude Desktop. This is reflected in the diagram, slides 4, 6 and 14, the README and the recording script (`python -m src.ai.chat "..."`).
2. Prices come from the Binance ETHUSDT daily close (`src/bronze/pull_prices.py`). The memo names CoinGecko.
3. Slide 5 says "Seven sources" (BigQuery, FBI, OFAC, ScamSniffer, incident reports and explorer labels, Binance, Alchemy). It lists BigQuery traces and token transfers as one row because bronze exports them together.
4. Q10 = `queries/q10_graphlookup_ask_twice.js` (Atlas `$graphLookup`), the fifth ask-it-twice method.

## For the lead

- `infra/replay_bybit.sh`, `infra/run_all.sh`, `infra/down.sh`, `.env.example` and the `src/silver`, `src/gold` job names are cited in the README and recording script as the memo plans them. Confirm the names once W1 and W4 land.
- The bucket name `ftm-aml-2ca76245` comes from `data/bronze_export_stats.csv`.
