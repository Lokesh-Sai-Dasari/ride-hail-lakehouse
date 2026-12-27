# Results

Command: `bash efabric_run.sh` (tests, small run, then `python run.py --memory 48g`), 27 December 2026.
Hardware: EFabric (UW-Madison Computer Sciences) CPU node, 32 cores, 64 GB. Spark 4.0.1, Delta 4.0.0, Java 17. 5 tests passed.

- 18 months, 357,072,598 trips in bronze, 356,996,329 in silver, 76,269 set aside. Total time 11.2 minutes including downloads.
- Rules broken: no distance 43,946; under one minute 30,193; over five hours 1,778; faster than 80 mph 306; ends before it starts 46.
- Loading the last month twice left all three tables with the same counts.
- Share of trips from 6 January 2025 that paid the toll fee: inside 99.4%, mixed 56.7%, outside 0.4%.

Change in speed inside the toll area minus change outside Manhattan. Days are paired with the same weekday 52 weeks earlier; intervals resample whole weeks 4,000 times.

| Hours | 2024 to 2025 (toll began) | 2023 to 2024 (placebo) |
|---|---|---|
| Full-toll hours | +2.63% (1.37 to 3.95) | -1.43% (-2.56 to -0.24) |
| Overnight | +2.94% (2.27 to 3.67) | -2.01% (-2.67 to -1.36) |
| All day | +2.63% (1.64 to 3.65) | -1.67% (-2.58 to -0.76) |

Trips inside the toll area fell from 18.64 million to 17.27 million, while trips outside Manhattan rose from 58.24 to 60.67 million.
