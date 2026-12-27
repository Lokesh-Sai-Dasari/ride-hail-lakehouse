"""Run the whole pipeline.  python run.py --smoke   (3 months, 200k trips each)   |   python run.py"""
import argparse
import json
import os
import shutil
import time

import pandas as pd
import requests

from lakehouse import effect, pipeline as p

FULL = [f"{y}-{m:02d}" for y in (2023, 2024, 2025) for m in range(1, 7)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--smoke", action="store_true")
    ap.add_argument("--memory", default="24g")
    ap.add_argument("--lake", default="lake")
    a = ap.parse_args()
    lake = os.path.abspath(a.lake + ("_smoke" if a.smoke else ""))
    shutil.rmtree(lake, ignore_errors=True)
    os.makedirs("out", exist_ok=True)
    os.makedirs("data", exist_ok=True)
    spark = p.spark_session(memory=a.memory)
    open("data/zones.csv", "wb").write(requests.get("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv", timeout=60).content)
    zones = spark.createDataFrame(pd.read_csv("data/zones.csv", keep_default_na=False)[["LocationID", "Borough"]])
    months = ["2023-01", "2024-01", "2025-01"] if a.smoke else FULL
    limit = 200_000 if a.smoke else None
    rows, t0 = [], time.time()
    for m in months:
        t = time.time()
        raw = p.download(m, "data/raw")
        t1 = time.time()
        c = p.load_month(spark, raw, m, lake, zones, limit)
        if m == months[-1]:  # load the last month again: nothing may change
            again = p.load_month(spark, raw, m, lake, zones, limit)
            c["same_after_reload"] = {k: again[k] for k in ("bronze", "silver", "quarantine")} == {k: c[k] for k in ("bronze", "silver", "quarantine")}
        os.remove(raw)
        c.update(download_s=round(t1 - t, 1), load_s=round(time.time() - t1, 1))
        rows.append(c)
        print(c, flush=True)
    q = spark.read.format("delta").load(f"{lake}/quarantine").groupBy("broken_rule").count().toPandas()
    gold = p.build_gold(spark, lake).toPandas()
    gold.to_csv("out/gold_daily.csv", index=False)
    res = {"months": rows, "bronze": sum(r["bronze"] for r in rows), "silver": sum(r["silver"] for r in rows),
           "quarantine_by_rule": dict(zip(q["broken_rule"], q["count"].astype(int).tolist())),
           "paid_toll_share": p.check_zone_list(spark, lake), "minutes": round((time.time() - t0) / 60, 1)}
    if not a.smoke:
        for name, peak in (("all_day", None), ("toll_peak_hours", True), ("overnight", False)):
            s = effect.daily_speed(gold, peak)
            res[name] = {"toll_2024_to_2025": effect.summary(s, 2025), "placebo_2023_to_2024": effect.summary(s, 2024)}
        s = effect.daily_speed(gold, True)
        s = s[(s["day"].dt.month <= 6)]
        res["peak_mph"] = {f"{y} {pl}": round(g["miles"].sum() / g["hours"].sum(), 2) for (y, pl), g in s.groupby([s["day"].dt.year, "place"])}
        res["trips"] = {f"{y} {pl}": int(g["trips"].sum()) for (y, pl), g in effect.daily_speed(gold).groupby([pd.to_datetime(effect.daily_speed(gold)["day"]).dt.year, "place"])}
    json.dump(res, open("out/metrics_smoke.json" if a.smoke else "out/metrics.json", "w"), indent=1)
    print(json.dumps(res, indent=1))
    spark.stop()


if __name__ == "__main__":
    main()
