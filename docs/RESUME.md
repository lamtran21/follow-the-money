# Resume checklist (checkpoint 2026-12-08, ~22:00 UTC)

Start a new Claude Code session in this folder and say: "Read docs/RESUME.md and continue."

## Done

| Piece | State | Report |
|---|---|---|
| Advisor plan | `docs/advisor_memo.md` (AI step changed to local Ollama) | — |
| Labels (W2) | Phemex 5 + Infini 2 verified seeds, 56 exits, 732 price rows, labels_all 2,950 rows | `docs/results/w2_labels.md` |
| Graph (W3) | Loaded to **Neo4j Aura** (7,674 nodes / 9,661 rels). PageRank via Aura Graph Analytics. Cypher 7,161 on Aura | `docs/results/w3_graph.md` |
| Streaming (W4) | Tested locally on real mainnet (25 min, 38,941 edges). Stream ask-it-twice 15,036 = 15,036 = 15,036. Cloud scripts written, not run | `docs/results/w4_streaming.md` |
| Serve (W5) | Loaded to **Atlas M0** (15 MB). Search indexes ready. `$graphLookup` 7,161 on Atlas. Streamlit runs locally | `docs/results/w5_serve.md` |
| Story (W7) | 16-slide deck, architecture diagram, data sources, data model, README, recording script | `docs/results/w7_story.md` |
| Bronze (W1) | 154.4M transfers on `gs://ftm-aml-2ca76245/bronze/` (41.7 GB) | `docs/results/w1_batch.md` |

## Not done, in order

1. **Batch (W1).** Follow the RESUME list in `docs/results/w1_batch.md`: recreate `ftm-spark` (`infra/dataproc/create_cluster.sh`), run silver_transfers, silver_addresses, gold_hops (January, 90 days, ask_twice), gold_features, watchlist; download gold to `data/gold/`; run `queries/q9_backtest.sql` (backtest A and B). Delete the cluster.
2. **AI (W6).** Follow the RESUME list in `docs/results/w6_ai.md`. Model: `qwen2.5:3b` for batch explanations (42 s per tool round trip on CPU, correct), `qwen2.5:7b` optional for the demo (93 s).
3. **Reload cloud stores with gold.** `python infra/with_cloud_env.py python src/graph/load_neo4j.py --edges data/gold/hop_edges` then `pagerank_gds.py --mode aura`; `python infra/with_cloud_env.py python src/serve/load_mongo.py` (gold inputs) and `run_mql_queries.py`.
4. **Fill the deck.** Put numbers into `slides/build/final_numbers.json`, run `node slides/build/build_final.js`, render with `slides/build/render_final.ps1`, check every line for contrastive wording.
5. **Cloud stream.** About 12 h before recording: `bash infra/stream_up.sh`. After recording: `bash infra/stream_down.sh`.
6. **Streamlit on Cloud Run** (`src/serve/app/Dockerfile`).
7. **Merge `docs/results/*.md` into `findings.md`**, final secret scan, `git push -u origin main` to github.com/lamtran21/follow-the-money.
8. **Lam:** record (`docs/recording_script.md`), zip.

## Before recording

- Resume AuraDB Free in the console if it paused (it pauses after 3 days idle).
- Start local Docker containers if needed: `docker start ftm-atlas ftm-neo4j redpanda redpanda-console`.
- Start Ollama (it runs at login on Windows; `ollama list` should show the models).

## Money

- Dataproc `ftm-spark`: auto-deletes after 30 idle minutes and at a hard deadline of 2026-12-08 23:50 UTC. Check with `gcloud dataproc clusters list --region us-central1`.
- GCS bucket `gs://ftm-aml-2ca76245`: 23.6 GB, about $0.50/month. Keep until grading.
- Nothing else in Google Cloud is running.

## Secrets

- `.env` holds all keys and is git-ignored. Cloud keys use `ATLAS_*`, `AURA_*`, `ETH_*`; `infra/with_cloud_env.py` maps them for a cloud run.
- The Aura credentials download (`Neo4j-*.txt`) is git-ignored. Move it out of the project folder.
