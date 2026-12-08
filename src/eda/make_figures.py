"""Static figures for the progress deck (figures/*.png). Palette: dataviz reference instance (light)."""
from pathlib import Path

import duckdb
import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
EDA, PQ, FIG = ROOT / "data" / "eda", ROOT / "data" / "parquet", ROOT / "figures"
FIG.mkdir(exist_ok=True)

SURFACE, INK, INK2, GRID = "#ffffff", "#0f1b2d", "#3a4a5e", "#e3e8ee"
S1, S2, S3 = "#00869c", "#e4a11b", "#c2412d"  # deck palette: teal (hop 2 / single series), gold (hop 1), red (seed); validated

plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "text.color": INK, "font.family": "Calibri", "font.size": 11,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.titlesize": 13, "axes.titleweight": "semibold", "axes.titlelocation": "left",
})


def save(fig, name):
    fig.tight_layout()
    fig.savefig(FIG / name, dpi=200)
    plt.close(fig)
    print("wrote", name)


# 1. Fan-out: cumulative wallets reached, by hop, days since exploit
fa = pd.read_csv(EDA / "fanout_first_arrival.csv")
fa["days"] = fa.hours_since_hack / 24
fig, ax = plt.subplots(figsize=(7.2, 4.0))
for hop, color, label in [(1, S2, "Hop 1"), (2, S1, "Hop 2")]:
    d = np.sort(fa.loc[fa.hop == hop, "days"].values)
    ax.step(d, np.arange(1, len(d) + 1), where="post", color=color, lw=2)
    ax.annotate(f"{label}: {len(d):,}", (d[-1], len(d)), xytext=(6, 0), textcoords="offset points",
                va="center", color=INK, fontsize=10)
ax.set_xlim(0, 20.5)
ax.set_xlabel("Days since exploit (Feb 21 2025, 14:16 UTC)")
ax.set_ylabel("Wallets reached (cumulative)")
ax.set_title("Bybit funds reached 7,161 wallets within 10 days, not hours")
ax.legend(["Hop 1", "Hop 2"], frameon=False, loc="upper left")
save(fig, "fanout.png")

# 2. Seed reservoir: daily outflow transfers from FBI-listed wallets
con = duckdb.connect()
con.execute("SET TimeZone='UTC'")
daily = con.execute(f"""
  WITH s AS (SELECT address FROM read_parquet('{(PQ/'seeds.parquet').as_posix()}') WHERE source='fbi_ic3_psa250226')
  SELECT CAST(date_trunc('day', block_timestamp) AS DATE) AS day, COUNT(*) AS n
  FROM read_parquet('{(PQ/'edges_raw.parquet').as_posix()}')
  WHERE hop = 1 AND from_address IN (SELECT address FROM s) GROUP BY 1 ORDER BY 1""").df()
fig, ax = plt.subplots(figsize=(7.2, 3.6))
ax.bar(daily.day.astype(str).str[5:], daily.n, color=S1, width=0.7)
ax.set_ylabel("Outgoing transfers")
ax.set_title("FBI-listed wallets released funds steadily for 11 days")
ax.grid(axis="x", visible=False)
for x, y in zip(daily.day.astype(str).str[5:], daily.n):
    if y == daily.n.max():
        ax.annotate(f"{y}", (x, y), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=9, color=INK2)
save(fig, "fbi_daily_outflow.png")

# 3. Degree distribution (population): complementary CDF, log-log
dg = pd.read_csv(EDA / "degree_hist.csv")
fig, ax = plt.subplots(figsize=(6.4, 4.0))
for dirn, color, label in [("out", S1, "Out-degree (distinct receivers)"), ("in", S2, "In-degree (distinct senders)")]:
    d = dg[dg.dir == dirn].sort_values("k")
    ccdf = 1 - (d.n.cumsum() - d.n) / d.n.sum()
    ax.loglog(d.k, ccdf, color=color, lw=2, label=label)
ax.set_xlabel("Degree k (distinct counterparties, 18 days)")
ax.set_ylabel("Share of addresses with degree ≥ k")
ax.set_title("Heavy-tailed degree: 73% of senders have one receiver")
ax.legend(frameon=False)
save(fig, "degree_ccdf.png")

# 4. Pass-through signature of hop-1 EOAs: dwell time and out/in ratio
dw = pd.read_csv(EDA / "dwell_hop1_eoa.csv")
eoa = dw[(~dw.is_contract) & dw.dwell_hours.notna()]
fig, axes = plt.subplots(1, 2, figsize=(9.6, 3.8))
mins = (eoa.dwell_hours * 60).clip(lower=0.1)
axes[0].hist(mins, bins=np.logspace(-1, 4, 36), color=S1, edgecolor=SURFACE, linewidth=1)
axes[0].set_xscale("log")
axes[0].axvline(mins.median(), color=INK2, lw=1, ls="--")
axes[0].annotate(f"median {mins.median():.0f} min", (mins.median(), axes[0].get_ylim()[1] * 0.9),
                 xytext=(5, 0), textcoords="offset points", fontsize=10, color=INK2)
axes[0].set_xlabel("Minutes from first tainted inflow to first outflow")
axes[0].set_ylabel("Hop-1 wallets")
axes[0].set_title("Dwell time")
axes[0].grid(axis="x", visible=False)
r = eoa.out_in_ratio.dropna().clip(0, 2)
axes[1].hist(r, bins=np.linspace(0, 2, 41), color=S1, edgecolor=SURFACE, linewidth=1)
share = ((r >= 0.95) & (r <= 1.05)).mean()
axes[1].annotate(f"{share:.0%} within 0.95–1.05", (1.05, axes[1].get_ylim()[1] * 0.9), xytext=(6, 0),
                 textcoords="offset points", fontsize=10, color=INK2)
axes[1].set_xlabel("ETH-eq out ÷ ETH-eq in (clipped at 2)")
axes[1].set_title("Out/in ratio")
axes[1].grid(axis="x", visible=False)
fig.suptitle(f"Hop-1 laundering wallets (n={len(eoa):,}) pass funds on within minutes, almost 1:1",
             x=0.01, ha="left", fontsize=13, fontweight="semibold")
save(fig, "passthrough.png")

# 5. Value distribution (population)
vh = pd.read_csv(EDA / "value_hist.csv")
fig, ax = plt.subplots(figsize=(6.4, 3.8))
ax.bar(vh.log10_eth, vh.n / 1e6, color=S1, width=0.75)
ax.set_xlabel("Transfer value, log10(ETH)")
ax.set_ylabel("Transactions (millions)")
ax.set_title("Most value transfers are 0.001–1 ETH; a dust tail below 1e-9")
ax.grid(axis="x", visible=False)
save(fig, "value_hist.png")
