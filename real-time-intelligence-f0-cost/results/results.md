# F0 test – results

All tests from 2026-12-14 to 2026-12-18. Prices in EUR, region Sweden Central.
Times in CET unless noted. Metrics app values are read from the hourly tooltips.

## Setup

| Part | Setting |
|---|---|
| Capacity | F0 (0 CUs), Sweden Central |
| Quota (Sweden Central) | 384 CU hours per day per category, OneLake 100,000, up to 20 on-demand capacities |
| Spend limits (start) | Real-Time Intelligence – Eventhouse 48, OneLake 24, all other categories 0 |
| Safety net | Azure budget 20 € per month on the resource group |
| Data | ShopEvents 100,000,000 rows (2026-08-18 to 2026-11-15), Users 1,000,000, Products 1,000 |

## Prices (Azure Retail Prices API, read 2026-12-15 and 2026-12-17)

| Meter | Price per CU hour |
|---|---|
| Eventhouse Capacity Usage CU (pay-as-you-go capacity) | 0.1732 € |
| Eventhouse OD On-Demand Usage CU (F0) | 0.2355 € (× 1.36) |
| Eventstream meters, OD On-Demand Usage CU (F0) | 0.5196 € (× 3) |

F2 for comparison: 2 × 0.1732 € = 0.35 € per hour, 8.31 € per day, 252.87 € per month (730 hours).
Break-even Eventhouse on F0 vs. F2: 35.3 CU hours per day (calculated).

## Day 1 – load 100 million rows (2026-12-14)

| Check | Value |
|---|---|
| Load | 10 blocks of 10 million rows, 4:04 to 4:31 min each, 43.6 min in total |
| CPU | 7:30 to 7:36 min per block, 75.4 min in total |
| Table | 14,072,942,393 bytes (14.07 GB) in 18 extents, 2,499,692 purchases |
| Metrics app | 16:00 = 3.47 CU h, 17:00 = 0.14 CU h (nothing started by me) |

Bill (export from 2026-12-17):

| Meter | Cost |
|---|---|
| Eventhouse OD On-Demand Usage CU | 0.8088 € (= 3.43 CU h) |
| OneLake Cache Data Stored | 0.0369 € |
| OneLake Storage Hot Data Stored | 0.0046 € |
| 6 OneLake operation meters | 0.0009 € |
| **Total** | **0.8512 €** |

The storage values of this day went up between the first export (2026-12-15) and the export from 2026-12-17. The 0.14 CU h from 17:00 never showed up in the bill.

## Day 2 – idle (2026-12-15, 2026-12-16 until the evening)

- Metrics app: no Eventhouse CU hours.
- Bill for 2026-12-15: no Eventhouse compute line, cache 0.0985 €, OneLake hot 0.0122 €, operations < 0.0001 €, total 0.1107 € (about 3.37 € per month, calculated).

## Day 3 – queries A–D (2026-12-16, 19:01 to 19:03 CET), 5 runs each

| Query | Median on F0 | Median on F64 trial (same data) |
|---|---|---|
| A – last 7 days | 0.03 s | 0.03 s |
| B – lookup and join | 0.75 s | 0.70 s |
| C – one session | 0.01 s | 0.00 s |
| D – full scan | 0.10 s | 0.06 s |

Metrics app: 18:00 = 0.08 CU h (before the first query), 19:00 = 0.38 CU h. Bill for 2026-12-16: Eventhouse compute 0.1008 € = 0.43 CU h for 20 runs in about two minutes. An Eventhouse is billed by UpTime, not per query, so this is the cost of the time it was awake. A single query was not tested.

## Day 4 – Eventstream, 24 hours (2026-12-17 08:38 to 2026-12-18 08:28)

Sample data "Bicycles", direct ingestion into the Eventhouse, no processing.
Limits: Real-Time Intelligence 48 (raised to 72 at 12:13), Eventhouse stayed at 48, all other categories 2.

| Hour (CET) | Eventhouse CU h | Eventstream CU h |
|---|---|---|
| 2026-12-17 08:00 (from 08:38) | 1.46 | 0.15 |
| 09:00 | 2.25 | 0.23 |
| 10:00 | 2.18 | 0.26 |
| 11:00 | 2.06 | 0.23 |
| 12:00 to 2026-12-18 05:00 | about 2.2 every hour | about 0.24 every hour |
| 2026-12-18 06:00 | 0.23 (limit reached) | 0.19 |
| 07:00 | 0 | 0.26 |
| 08:00 (paused at 08:28, then limit raised) | 0.23 | 0.23 |

- Around 06:00 the Eventhouse was blocked by its limit of 48 CU h. Even `Bicycles | count` failed: "Unable to complete the action because your organization's Fabric compute capacity has exceeded its limits."
- The Eventstream kept running and kept costing. After the pause at 08:28 the flat charge went on until the Eventstream was deleted: Metrics app 0.19, 0.27 and 0.22 CU h in the hours 09 to 11, 0 from 12:00.
- The values for 08:00 were first read at about 08:30, before the hour was complete (0 and 0.11). The final values are 0.23 and 0.23.
- After raising the Eventhouse limit to 72, the Eventhouse caught up all events.

Rows per ingestion hour (UTC):

| Hour (UTC) | Rows |
|---|---|
| 2026-12-17 07:00 (from 07:38) | 13,110 |
| 2026-12-17 08:00 to 2026-12-18 04:00 | 36,000 every hour |
| 2026-12-18 05:00 | 570 |
| 2026-12-18 06:00 | 0 |
| 2026-12-18 07:00 (after raising the limit) | 88,590 |
| **Total** | **858,270** (expected about 858,000, no data lost) |

First estimate for a full day (calculated from 09:00 to 11:00): Eventhouse about 52 CU h = 12.25 €, Eventstream about 5.8 CU h = 3.01 €, total 15.26 € per day (F2: 8.31 €).

Bill (export from 2026-12-19, days in UTC):

| Meter | 2026-12-17 | 2026-12-18 |
|---|---|---|
| Eventhouse OD On-Demand Usage CU | 8.3877 € (35.6 CU h) | 3.8193 € (16.2 CU h) |
| Eventstream Flat OD On-Demand Usage CU | 1.8408 € (3.5 CU h) | 1.2061 € (2.3 CU h) |
| Eventstream Data Traffic OD On-Demand Usage CU | 0.0398 € | 0.0203 € |
| OneLake storage and operations | 0.1122 € | 0.0901 € |
| **Total** | **10.3805 €** | **5.1358 €** |

- 2026-12-17 holds only streaming (16.4 hours from 07:38 UTC): Eventhouse 2.18 CU h per hour, Eventstream flat 0.216 CU h per hour.
- For 24 hours: Eventhouse 52.2 CU h = 12.30 €, Eventstream 2.76 €, total **15.06 € per day** (calculated).
- Until the block at 05:01 UTC: about 47 CU h for the Eventhouse (calculated), right at the limit of 48.
- 2026-12-18 also holds the catch-up and the Copilot tests. The flat Eventstream charge ran about 10.5 hours, until the Eventstream was deleted: **pausing the source does not stop the flat charge.**

## Total cost of the test (2026-12-14 to 2026-12-18)

| Day (UTC) | Cost |
|---|---|
| 2026-12-14 | 0.8512 € |
| 2026-12-15 | 0.1107 € |
| 2026-12-16 | 0.2117 € |
| 2026-12-17 | 10.3805 € |
| 2026-12-18 | 5.1358 € |
| **Total** | **16.69 €** |

## Data connection needs Copilot

Tested on 2026-12-18 with all unused categories on 0:

| Copilot limit | Existing connection | New connection (Get data) |
|---|---|---|
| 0 | warning within minutes | "Failed to create data connection" |
| 2 | works (warning gone after about 4 minutes) | works |

The Metrics app shows no Copilot usage.
