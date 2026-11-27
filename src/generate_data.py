"""Synthetic Toronto transit delay event generator.

Generates clearly SYNTHETIC, TTC-style delay events for portfolio/demo use.
The routes, stations and cause codes are modelled on the shape of public
transit delay reporting, but every row is randomly generated -- this is not
real TTC data and was not collected from any operational system.

The generator deliberately injects a small number of duplicate rows and
dirty values (negative delays, blank cause codes, stray whitespace, mixed
case) so the Silver cleaning layer has something realistic to clean.

Usage:
    python -m src.generate_data --rows 5000 --days 14 --out data/raw/events.csv
"""

from __future__ import annotations

import argparse
import random
from datetime import datetime, timedelta

import pandas as pd

ROUTES = {
    "Line 1 (Yonge-University)": ["Bloor-Yonge", "St George", "Union", "Finch",
                                  "Sheppard-Yonge", "St Clair", "Queen", "Osgoode"],
    "Line 2 (Bloor-Danforth)": ["Bloor-Yonge", "Kennedy", "Kipling", "Yonge",
                                "Pape", "Dufferin", "Main Street", "Victoria Park"],
    "501 Queen (streetcar)": ["Long Branch", "Roncesvalles", "Queen & Bathurst",
                              "Queen & Yonge", "Queen & Broadview", "Neville Park"],
    "504 King (streetcar)": ["Dundas West Stn", "King & Spadina", "St Andrew",
                             "King & Parliament", "Distillery Loop"],
    "32 Eglinton West (bus)": ["Eglinton West Stn", "Eglinton & Dufferin",
                               "Eglinton & Keele", "Renforth & Eglinton"],
    "85 Sheppard East (bus)": ["Sheppard-Yonge Stn", "Don Mills & Sheppard",
                               "Agincourt", "Rouge Hill GO"],
    "100 Flemingdon Park (bus)": ["Don Mills Stn", "Flemingdon Park",
                                   "Eglinton & Don Mills"],
}

CAUSE_CODES = ["MECH", "SIG", "TRACK", "SEC", "WEATHER", "OPERATIONAL", "PASSENGER"]
CAUSE_WEIGHTS = [0.22, 0.20, 0.10, 0.08, 0.10, 0.18, 0.12]

PEAK_HOURS = {7, 8, 16, 17, 18}


def _random_timestamp(rng: random.Random, start: datetime, days: int) -> datetime:
    day = start + timedelta(days=rng.randrange(days))
    # Bias event times towards service peaks (morning/evening rush + midday).
    hour = rng.choices(
        population=list(range(5, 24)),
        weights=[3 if h in PEAK_HOURS else (2 if 10 <= h <= 15 else 1)
                 for h in range(5, 24)],
    )[0]
    return day.replace(hour=hour, minute=rng.randrange(60),
                       second=rng.randrange(60), microsecond=0)


def generate_events(rows: int = 5000, days: int = 14, seed: int = 42,
                    start: datetime | None = None,
                    dirty_fraction: float = 0.02) -> pd.DataFrame:
    """Return a DataFrame of synthetic raw (Bronze-shaped) delay events."""
    rng = random.Random(seed)
    start = start or datetime(2026, 11, 2, 5, 0, 0)  # a Monday
    route_names = list(ROUTES)

    records = []
    for i in range(rows):
        route = rng.choice(route_names)
        station = rng.choice(ROUTES[route])
        ts = _random_timestamp(rng, start, days)
        cause = rng.choices(CAUSE_CODES, weights=CAUSE_WEIGHTS)[0]
        # Peak-hour incidents run longer on average.
        base = rng.expovariate(1 / 9.0) if ts.hour in PEAK_HOURS else rng.expovariate(1 / 6.0)
        delay = max(1, round(base))
        records.append({
            "event_id": f"EVT-{i + 1:06d}",
            "route": route,
            "station": station,
            "event_timestamp": ts.isoformat(),
            "delay_minutes": delay,
            "cause_code": cause,
            "direction": rng.choice(["NB", "SB", "EB", "WB"]),
            "vehicle_id": f"V{rng.randrange(1000, 9999)}",
        })

    df = pd.DataFrame.from_records(records)

    # Inject duplicates (same event_id re-delivered, as happens with retries).
    n_dup = max(1, int(rows * 0.01))
    dups = df.sample(n=n_dup, random_state=seed)
    df = pd.concat([df, dups], ignore_index=True)

    # Inject dirty rows for the Silver layer to reject/repair.
    n_dirty = int(len(df) * dirty_fraction)
    if n_dirty:
        idx = df.sample(n=n_dirty, random_state=seed + 1).index
        for j, i in enumerate(idx):
            kind = j % 4
            if kind == 0:
                df.loc[i, "delay_minutes"] = -rng.randrange(1, 10)   # impossible value
            elif kind == 1:
                df.loc[i, "cause_code"] = ""                          # missing cause
            elif kind == 2:
                df.loc[i, "cause_code"] = str(df.loc[i, "cause_code"]).lower() + " "
            else:
                df.loc[i, "station"] = "  " + str(df.loc[i, "station"]) + " "

    return df.sample(frac=1.0, random_state=seed).reset_index(drop=True)  # shuffle


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default="data/raw/events.csv")
    args = parser.parse_args()

    df = generate_events(rows=args.rows, days=args.days, seed=args.seed)
    df.to_csv(args.out, index=False)
    print(f"Wrote {len(df):,} synthetic events to {args.out}")


if __name__ == "__main__":
    main()
