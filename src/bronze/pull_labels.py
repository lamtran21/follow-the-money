"""Pull public label lists and build the combined, effective-dated label table.

Raw files (written to data/raw/labels/ with the pull date in the name):
  scamsniffer_address_<date>.json   github.com/scamsniffer/scam-database blacklist/address.json
  ofac_eth_<date>.txt               github.com/0xB10C/ofac-sanctioned-digital-currency-addresses (branch lists)
  ofac_eth_history_<date>.json      every commit of sanctioned_addresses_ETH.txt, with the address set per commit
Reused raw file: fbi_psa250226.html (FBI IC3 PSA I-022625-PSA, Bybit / TraderTraitor).
Hand-built inputs: data/seeds/incidents/*.csv (verified_onchain rows only), data/labels/exits.csv.

Effective dates
  OFAC: effective_from = first mirror commit that lists the address (mirror starts 2022-09-03),
        effective_to = first later commit that drops it. Tornado Cash (dropped in the 2025-03-22 commit,
        Treasury delisting 2025-03-21): effective_from 2022-08-08, effective_to 2025-03-21, category sanctions.
  FBI / incidents: effective_from = incident date. ScamSniffer and exits: open-ended.

Output: data/labels/labels_all.csv
  address, source, category, incident_id, published_at, effective_from, effective_to, source_url
"""
from __future__ import annotations

import datetime as dt
import json
import re
import urllib.request
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw" / "labels"
LAB = ROOT / "data" / "labels"
INC = ROOT / "data" / "seeds" / "incidents"
OUT = LAB / "labels_all.csv"
ADDR = re.compile(r"0x[0-9a-fA-F]{40}")
TODAY = dt.datetime.now(dt.timezone.utc).date().isoformat()

SCAM_URL = "https://raw.githubusercontent.com/scamsniffer/scam-database/main/blacklist/address.json"
OFAC_REPO = "0xB10C/ofac-sanctioned-digital-currency-addresses"
OFAC_FILE = "sanctioned_addresses_ETH.txt"
OFAC_RAW = f"https://raw.githubusercontent.com/{OFAC_REPO}/{{ref}}/{OFAC_FILE}"
OFAC_COMMITS = f"https://api.github.com/repos/{OFAC_REPO}/commits?sha=lists&path={OFAC_FILE}&per_page=100"
OFAC_PAGE = f"https://github.com/{OFAC_REPO}/blob/lists/{OFAC_FILE}"
TC_DELIST = "2025-03-21"
TC_DESIGNATED = "2022-08-08"
TC_URL = "https://home.treasury.gov/news/press-releases/sb0057"
FBI_URL = "https://www.ic3.gov/PSA/2025/PSA250226"
BYBIT_EXPLOITER = "0x47666fab8bd0ac7003bce3f5c3585383f09486e2"


def get(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "ftm-labels/1.0"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()


def addrs(text: str) -> set[str]:
    return {m.lower() for m in ADDR.findall(text)}


def pull_scamsniffer() -> set[str]:
    body = get(SCAM_URL)
    (RAW / f"scamsniffer_address_{TODAY}.json").write_bytes(body)
    return {a.strip().lower() for a in json.loads(body) if isinstance(a, str) and ADDR.fullmatch(a.strip())}


def pull_ofac() -> tuple[set[str], dict[str, str], dict[str, str], set[str]]:
    """Return current set, first-seen date, dropped date, and the Tornado Cash set."""
    commits = json.loads(get(OFAC_COMMITS))
    commits = sorted(({"sha": c["sha"], "date": c["commit"]["committer"]["date"][:10]} for c in commits),
                     key=lambda c: c["date"])
    for c in commits:
        c["addresses"] = sorted(addrs(get(OFAC_RAW.format(ref=c["sha"])).decode()))
    (RAW / f"ofac_eth_history_{TODAY}.json").write_text(json.dumps(commits, indent=1))
    current = get(OFAC_RAW.format(ref="lists")).decode()
    (RAW / f"ofac_eth_{TODAY}.txt").write_text(current)
    cur = addrs(current)

    first, dropped, tc = {}, {}, set()
    prev: set[str] = set()
    for c in commits:
        s = set(c["addresses"])
        for a in s - prev:
            first.setdefault(a, c["date"])
            dropped.pop(a, None)
        for a in prev - s:
            dropped[a] = c["date"]
            if "2025-03-21" <= c["date"] <= "2025-03-31":
                tc.add(a)
        prev = s
    return cur, first, dropped, tc


def main() -> None:
    rows = []

    def add(address, source, category, incident_id, published_at, eff_from, eff_to, url):
        rows.append(dict(address=address.lower(), source=source, category=category, incident_id=incident_id,
                         published_at=published_at, effective_from=eff_from, effective_to=eff_to, source_url=url))

    scam = pull_scamsniffer()
    old_scam = set()
    old_path = RAW / "scamsniffer_address.json"
    if old_path.exists():
        old_scam = {a.lower() for a in json.loads(old_path.read_text()) if isinstance(a, str)}
    for a in sorted(scam):
        add(a, "scamsniffer", "scam", "", "2026-11-15" if a in old_scam else TODAY, "", "", SCAM_URL)

    cur, first, dropped, tc = pull_ofac()
    for a in sorted(set(first) | cur):
        if a in tc:
            add(a, "ofac_sdn", "sanctions", "tornado_cash", TC_DESIGNATED, TC_DESIGNATED, TC_DELIST, TC_URL)
            add(a, "ofac_sdn_history", "mixer", "tornado_cash", TC_DESIGNATED, TC_DESIGNATED, "", OFAC_PAGE)
        else:
            add(a, "ofac_sdn", "sanctions", "", first.get(a, TODAY), first.get(a, TODAY),
                "" if a in cur else dropped.get(a, ""), OFAC_PAGE)

    html = (RAW / "fbi_psa250226.html").read_text(encoding="utf-8", errors="ignore")
    for a in sorted(addrs(html)):
        add(a, "fbi_ic3_psa250226", "hack_proceeds", "bybit_2025_02_21", "2025-02-26", "2025-02-21", "", FBI_URL)
    add(BYBIT_EXPLOITER, "public_reporting_onchain_verified", "hack_proceeds", "bybit_2025_02_21",
        "2025-02-21", "2025-02-21", "", "findings.md F5 (src/labels/verify_exploiter.sql)")

    for f in sorted(INC.glob("*.csv")):
        df = pd.read_csv(f)
        if "verified_onchain" not in df.columns:
            continue
        for r in df[df.verified_onchain.astype(str) == "True"].itertuples():
            day = r.incident_id.rsplit("_", 3)[-3:]
            add(r.address, f"incident_{r.source}", r.category, r.incident_id, r.published_at,
                "-".join(day), "", r.source_url)

    ex = pd.read_csv(LAB / "exits.csv")
    for r in ex.itertuples():
        add(r.address, "exits_etherscan_label", r.category, "", TODAY, "", "", r.source_url)

    out = pd.DataFrame(rows).drop_duplicates(["address", "source", "category"])
    OUT.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(OUT, index=False)
    print(f"scamsniffer {len(scam)} (new since 2026-11-15: {len(scam - old_scam)}, gone: {len(old_scam - scam)})")
    print(f"ofac current {len(cur)}, ever listed {len(set(first) | cur)}, tornado cash {len(tc)}, "
          f"other dropped {len(set(dropped) - tc - cur)}")
    print(f"labels_all rows {len(out)}, distinct addresses {out.address.nunique()}")
    print(out.groupby(["source", "category"]).size().to_string())


if __name__ == "__main__":
    main()
