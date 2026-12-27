# ride-hail-lakehouse

On 5 January 2025 New York began charging vehicles to enter Manhattan south of 60th Street. This project loads the city's public record of every Uber and Lyft trip for three half-years, 357 million trips, and asks one question: **did rides inside the toll area get faster?**

Built with AI pair-programming (Claude Code); I reviewed and ran it.

## What it found (January to June, 2023 to 2025)

Average speed during the hours when the full toll applies:

| | 2023 | 2024 | 2025 |
|---|---|---|---|
| Trips that stay inside the toll area | 8.35 mph | 8.02 mph | 8.25 mph |
| Trips that stay outside Manhattan | 13.32 mph | 12.99 mph | 13.05 mph |

- **Yes, a little.** After the toll began, rides inside the area sped up **2.6% more** than rides outside Manhattan (95% interval 1.4% to 3.9%).
- **The year before went the other way.** The same comparison for 2023 to 2024, when there was no toll, should give about zero. It gives -1.4%: the toll area had been slowing down faster than the rest of the city. So the two areas were not moving in step, and 2.6% should be read as "a slowdown turned into a small speed-up", not as an exact effect of the toll.
- **Overnight speeds rose as well** (2.9%), although the overnight toll is much lower. That is one more reason not to credit the toll with all of it.

## How it works

The data goes through three stages, stored as Delta tables (files with a transaction log, the format Databricks uses):

1. **Bronze** keeps each month as delivered, with the same columns and types in every month. The toll column only exists from 2025.
2. **Silver** keeps trips that pass eight written rules. The other 76,269 trips go to a quarantine table with the name of the rule they broke.
3. **Gold** has one row per day, area and time of day, small enough to analyse on a laptop.

Two checks guard the result. Loading a month a second time leaves every count unchanged. And the hand-written list of toll zones was tested against the data: 99.4% of trips inside the listed zones paid the toll fee, against 0.4% of trips outside Manhattan.

## Run it

Needs Java 17 and Python 3.12 on Linux or macOS.

```
pip install -r requirements.txt
python -m pytest -q
python run.py --smoke     # 3 months, 200,000 trips each, under a minute
python run.py             # 18 months; about 9 GB of downloads, deleted as it goes
```

It was run on a university compute cluster with Spark in local mode (32 cores, one machine), not on Databricks or AWS.

Data: [NYC Taxi & Limousine Commission trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
