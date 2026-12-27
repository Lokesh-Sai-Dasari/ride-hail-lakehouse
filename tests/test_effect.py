import numpy as np
import pandas as pd
from lakehouse import effect


def fake(boost):
    days = pd.date_range("2023-01-01", "2025-06-30")
    rng = np.random.default_rng(1)
    rows = []
    for place, base in (("toll_zone", 8.0), ("outside", 14.0)):
        v = base * np.exp(rng.normal(0, .02, len(days)))
        if place == "toll_zone":
            v = np.where(days >= "2025-01-05", v * boost, v)
        rows.append(pd.DataFrame({"day": days, "place": place, "peak": True, "trips": 10, "miles": v, "hours": 1.0}))
    return effect.daily_speed(pd.concat(rows))


def test_finds_a_planted_speed_up():
    r = effect.summary(fake(1.05), 2025, reps=300)
    assert abs(r["effect_pct"] - 5) < 0.7 and r["low"] < r["effect_pct"] < r["high"]


def test_reports_nothing_when_nothing_happened():
    assert abs(effect.summary(fake(1.05), 2024, reps=300)["effect_pct"]) < 0.7
    assert abs(effect.summary(fake(1.0), 2025, reps=300)["effect_pct"]) < 0.7
