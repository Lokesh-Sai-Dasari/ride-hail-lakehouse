"""Did rides inside the toll area get faster than rides elsewhere? A difference-in-differences on daily speeds.

change(year) = log speed ratio, year vs the year before, matched by weekday and week.
effect = change inside the toll area minus change outside Manhattan.
The same sum for 2023 -> 2024, when no toll existed, is the placebo: it should be close to zero.
"""
import numpy as np
import pandas as pd


def daily_speed(gold, peak=None):
    g = gold if peak is None else gold[gold["peak"] == peak]
    g = g.groupby(["day", "place"], as_index=False)[["trips", "miles", "hours"]].sum()
    g["speed"] = g["miles"] / g["hours"]
    g["day"] = pd.to_datetime(g["day"])
    return g


def weekly_gap(speed, year, start="01-06", end="06-28"):
    """One number per matched day pair (a day and the day 52 weeks earlier): inside change minus outside change."""
    p = speed.pivot(index="day", columns="place", values="speed")
    now = p[(p.index >= f"{year}-{start}") & (p.index <= f"{year}-{end}")]
    prev = p.reindex(now.index - pd.Timedelta(days=364))
    d = np.log(now.to_numpy()) - np.log(prev.to_numpy())
    d = pd.DataFrame(d, index=now.index, columns=now.columns)
    return (d["toll_zone"] - d["outside"]).dropna(), d["toll_zone"].dropna(), d["outside"].dropna()


def summary(speed, year, reps=4000, seed=0):
    gap, inside, outside = weekly_gap(speed, year)
    weeks = [w.to_numpy() for _, w in gap.groupby(pd.Grouper(freq="W")) if len(w)]
    rng = np.random.default_rng(seed)
    boot = [np.concatenate([weeks[i] for i in rng.integers(0, len(weeks), len(weeks))]).mean() for _ in range(reps)]
    pct = lambda x: float(100 * (np.exp(x) - 1))
    return {"days": int(len(gap)), "inside_pct": pct(inside.mean()), "outside_pct": pct(outside.mean()),
            "effect_pct": pct(gap.mean()), "low": pct(np.percentile(boot, 2.5)), "high": pct(np.percentile(boot, 97.5))}
