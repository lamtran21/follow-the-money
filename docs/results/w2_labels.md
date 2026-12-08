# W2 Labels results (2026-12-08)

## Numbers

| Item | Count |
|---|---|
| Phemex Ethereum addresses found in public sources | 6 (5 attacker side, 1 victim hot wallet) |
| Phemex seeds verified on-chain and kept | 5 |
| Infini Ethereum addresses found in public sources | 4 |
| Infini seeds verified on-chain and kept | 2 |
| Rejected incident addresses | 3 (listed in `data/seeds/incidents/rejected.csv`) |
| Exit addresses (`data/labels/exits.csv`) | 56: 21 exchange, 15 dex, 12 bridge, 5 mixer, 3 router |
| ScamSniffer addresses (fresh pull) | 2,530 |
| OFAC ETH addresses, current list | 123 |
| OFAC ETH addresses ever listed (mirror history, 28 commits) | 215 |
| Tornado Cash addresses with effective_to 2025-03-21 | 90 |
| `labels_all.csv` rows / distinct addresses | 2,950 / 2,855 |
| Price days (`prices_daily.csv`) | 122 days × 6 symbols = 732 rows |
| BigQuery billed by W2 | 6.78 GB (2.48 Phemex + 4.30 Infini), cap 10 GB per query |

## Phemex (2025-01-23) — `data/seeds/incidents/phemex.csv`

Sources: Blockscope Research Ethereum page (https://research.blockscope.co/the-phemex-heist-multichain-innovation-or-securit/ethereum, 2025-01-24) and Rekt (https://rekt.news/phemex-rekt). Phemex's own timeline (https://phemex.com/announcements/phemex-hot-wallet-security-incident-update-and-timeline, 2025-01-26) gives detection at 11:30 UTC and lists no addresses. The Block reports the 0x5b34 prefix and "at least eight" Ethereum addresses with no full list. The Etherscan label page "phemex-hacker" returned no entries.

Check: `data/seeds/incidents/verify_phemex.sql` (traces for ETH, token_transfers for tokens, 2025-01-23..24, flows from the hot wallet `0x50be13b5…6772` or between candidates). Result in `verify_phemex_result.csv`.

| Address | Role | On-chain evidence |
|---|---|---|
| 0x5b34414e95a8b8d0b16a39baf5b97cec1d517e22 | exploiter | 177 transfers of 177 assets from the hot wallet, 11:49:47–13:31:35 UTC, incl. 523.7 ETH, 1,767,958 USDC, 744,696 USDT |
| 0x6c42f03d730b7643939fa1d00416cb2985ed9cf3 | laundering | 1,767,958 USDC from the exploiter; 946.7 ETH on to 0x140dea |
| 0x17bcc630b1409637d42dfb278f8e2ea9fc862631 | laundering | 744,696 USDT from the exploiter; 2,093.9 ETH on to 0x140dea |
| 0x069987773b3dee7ac4affb9f06a4a90f9984ab10 | laundering | 12 tokens (PEPE, AAVE, WBTC, SUSHI, …) from the exploiter; 1,082.6 ETH on to 0x140dea |
| 0x140dea3b704d724ddff41597b35a10ce0189661f | laundering | 4,644.5 ETH in on 2025-01-23 from the four wallets above |

The money moved in a hub pattern: hot wallet → exploiter → three side wallets that swap to ETH → one consolidation wallet. The hops all fall within 11:49–15:01 UTC.

## Infini (2025-02-24) — `data/seeds/incidents/infini.csv`

Source: Rekt (https://rekt.news/infini-rekt, 2025-02-24) plus the Etherscan tag "Infini Exploiter 2" on 0xfcc8. Check: `verify_infini.sql` (2025-02-23..25, ETH plus USDC/USDT/DAI/WETH). Result in `verify_infini_result.csv`.

| Address | Role | On-chain evidence |
|---|---|---|
| 0x3ac96134fb0e42a52d33045aee50b89790f05ed0 | exploiter | 49,516,660 USDC from Infini contract 0x9a79 at 2025-02-24 02:15:59 UTC, swapped to DAI and then to ETH 02:36–02:51 |
| 0xfcc8ad911976d752890f2140d9f4edd2c64a6e49 | laundering | 17,696.2 ETH from 0x3ac9, 03:40–03:53 UTC |

## Rejected

| Address | Reason |
|---|---|
| 0x50be13b54f3eebbe415d20250598d81280e56772 | Phemex hot wallet (victim). Used as the check source only. |
| 0xc49b5e5b9da66b9126c1a62e9761e6b2147de3e1 | Infini role holder and deployer (Rekt). No transfer above 1 unit of ETH/USDC/USDT/DAI/WETH on 2025-02-23..25, so there is no stolen value to trace from it. |
| 0x9a79f4105a4e1a050ba0b42f25351d394fa7e1dc | Drained Infini contract on the victim side. It redeemed 49.6M USDC from Morpho vault addresses and sent it out. Seeding it would taint Infini's own vault flows. |

Other-chain Phemex addresses (BSC, Base, Arbitrum, Polygon, Optimism, zkSync, XDC, ETC) from Rekt were left out because the pipeline covers Ethereum only.

## Exits — `data/labels/exits.csv`

There are 56 rows. Each one is an Etherscan public name tag fetched on 2026-12-08, and each row's source_url is the Etherscan address page. One candidate (0xa0c68c63…, Polygon RootChainManager) had no tag and was dropped.
- F18 is confirmed. 0xd37bbe5744d730a1d98d8dc97c42f0ca46ad7146 carries the tag "THORChain: THORChain Router v4.1.1". The older router 0x3624…6976 ("v3.0.1") is also in the table.
- The eXch hot wallet 0xf1da173228fcf015f43f3ea15abbb51f0d8f1123 carries the Etherscan tag "eXch: Hot wallet", and eXch named the same address in its own statement (https://cointelegraph.com/news/crypto-exchangexch-denies-laundering-bybit-hacked-funds).
- Two Infini laundering hops, 0x00000011…89be and 0x9ed181da…a165, are labeled "UniswapX: Dutch Order Reactor V2" and "0x: Settler MetaTxn V1.7". So both are DEX contracts.
- One Phemex hop, 0x66a9893c…a8af, is the Uniswap Universal Router v2.

## Label lists — `src/bronze/pull_labels.py` → `data/labels/labels_all.csv`

- ScamSniffer: `raw.githubusercontent.com/scamsniffer/scam-database/main/blacklist/address.json` → `data/raw/labels/scamsniffer_address_2026-12-08.json`. It holds 2,530 addresses, the same set as the 2026-11-15 pull. The public GitHub file was last committed on 2024-02-28, so this public repo is a static list. The live daily feed needs ScamSniffer's API. effective_from is left open.
- OFAC: the 0xB10C mirror (branch `lists`) → `ofac_eth_2026-12-08.txt` (123 addresses). The script also fetched all 28 commits of the ETH file → `ofac_eth_history_2026-12-08.json`. For each address, effective_from is its first listing commit (the mirror starts on 2022-09-03) and effective_to is the commit that drops it.
- Tornado Cash: the 2025-03-22 mirror commit drops 90 addresses, which matches the Treasury delisting on 2025-03-21 (https://home.treasury.gov/news/press-releases/sb0057). Each of these addresses gets two rows. The first is source ofac_sdn, category sanctions, effective 2022-08-08 to 2025-03-21. The second is source ofac_sdn_history, category mixer, open-ended. Two other addresses left the list on 2022-11-09 and 2024-01-12.
- FBI IC3 PSA250226: 51 addresses, effective_from 2025-02-21. The Bybit exploiter from F5 is also included.
- Incident seeds are included only where verified_onchain is True, along with the 56 exits.

## Prices — `src/bronze/pull_prices.py` → `data/labels/prices_daily.csv`

- Source: the Binance public market data API, `https://data-api.binance.vision/api/v3/klines?symbol=ETHUSDT&interval=1d`. It needs no key. Docs: https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints. Use falls under the Binance Terms of Use (https://www.binance.com/en/terms), and the data is public market data with no account required.
- The usd value is the daily close of the UTC candle, quoted in USDT and treated as USD.
- Covered dates: 2025-01-01 to 2025-04-01 (91 days) and 2026-11-08 to 2026-12-08 (31 days). The 2026-12-08 close is a partial candle from the run time.
- Assumptions: ETH, WETH and stETH all use the ETHUSDT close. USDT, USDC and DAI are set to 1.0.
- Spot checks: ETH closed at 3,338.21 on 2025-01-23, 2,663.00 on 2025-02-21 and 2,513.52 on 2025-02-24.
- wstETH, mETH and cmETH have no rows. They trade above 1 ETH, so W1 needs a ratio for them.
