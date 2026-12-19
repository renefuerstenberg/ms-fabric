# Fabric F0 capacity for Real-Time Intelligence: cheap when idle, almost twice the price of F2 when streaming

Microsoft Fabric F0 has zero capacity units. You pay only for what you use, billed on demand per CU hour.
I tested it with an Eventhouse, 100 million rows and an Eventstream, and checked every cent in Azure Cost Management.

This folder has the KQL scripts and all results, so you can run the same test with your own F0 capacity.

Blog article: [Fabric F0 capacity for Real-Time Intelligence: cheap when idle, almost twice the price of F2 when streaming](https://renefuerstenberg.de/microsoftfabric/fabric-f0-real-time-intelligence-eventhouse-cost/)

![On-demand Compute in the Capacity Metrics app, 2026-12-14 to 2026-12-18](images/on-demand-compute_14-18dec.png)

## The test in short

| Day | What I did | Result |
|---|---|---|
| 1 | Load 100 million rows into the Eventhouse | 0.85 € |
| 2 | Leave the Eventhouse idle | no compute, only storage: 0.11 € per day for 14 GB |
| 3 | Run 4 queries, 5 times each | 20 queries in about two minutes: 0.10 €, about as fast as on an F64 |
| 4 | Stream sample data with Eventstream for 24 hours | 15.06 € per day (calculated from the bill), blocked after about 21 hours by the spend limit, no data lost |

The whole test cost 16.69 €. On an F2 one day costs 8.31 €. Below 35.3 Eventhouse CU hours per day F0 is cheaper, above it F2 wins, as long as the load fits into 2 CUs. The stream used about 2.4 CUs on average; I didn't test if an F2 can carry it (an F4 costs 16.63 € per day).

An Eventhouse is billed by UpTime (active seconds × virtual cores), not per query: see [Eventhouse and KQL Database consumption](https://learn.microsoft.com/fabric/real-time-analytics/kql-database-consumption).

All numbers: [results/results.md](results/results.md)

## Files

| File | What it is |
|---|---|
| `HOW-TO.md` | Step-by-step guide to run the test yourself |
| `Fabric/01_setup_and_load.kql` | Tables, Products, Users, the function `GenShopEvents(k)` and the 10 load commands for ShopEvents |
| `Fabric/02_queries.kql` | The 4 test queries (A–D) and the median query on `.show queries` |
| `Fabric/03_stream_checks.kql` | Checks for the Eventstream test: rows per ingestion hour |
| `results/results.md` | All measured values |
| `results/cost-management/` | Cost Management export, grouped by meter |
| `results/retail-prices_eventstream_sweden-central.json` | Eventstream prices from the Azure Retail Prices API |

## How to run it

The detailed step-by-step guide is in [HOW-TO.md](HOW-TO.md). The short version:

1. **Check your quota.** Azure portal → Quotas → Microsoft Fabric. In some regions all on-demand quotas are 0.
2. **Create an F0 capacity** in the Azure portal.
3. **Set the spend limits first.** Fabric admin portal → Capacity settings → your F0 → On-demand billing (Preview). A new F0 allows the full quota in every category. I used: Real-Time Intelligence – Eventhouse 48, OneLake 24, all others 0.
4. **Add an Azure budget** on the resource group as a second safety net. Spend limits are not a billing cap.
5. **Create a workspace** on the F0 capacity and an Eventhouse.
6. **Run `Fabric/01_setup_and_load.kql`** in a KQL queryset, block by block. Run the 10 load commands one after the other, not as one script.
7. **Run `Fabric/02_queries.kql`**, every query 5 times, then the median query.
8. **Optional: Eventstream.** Set Real-Time Intelligence and **Copilot** above 0 (see below), create an Eventstream with the sample data "Bicycles" and direct ingestion into the Eventhouse. Raise the Eventhouse limit too: a stream needs more than 48 CU hours per day.
9. **Compare** the Capacity Metrics app (page On-demand Compute) with Cost Management. Wait one to two days until a day is final.

## Traps

- **Quota can be 0** in your home region.
- **Default limit = full quota** in every category. Set limits before you assign a workspace.
- **Spend limits are not a billing cap.** Fabric checks the last 24 hours every five minutes.
- **Old Capacity Metrics app:** update it to get the page On-demand Compute.
- **Long scripts in the KQL queryset** can lose the connection. Load block by block.
- **Types must match:** `toint(rand() * 1000) + 1` is a long. Use `toint(rand() * 1000 + 1)`.
- **A new limit needs a few minutes** (4 to more than 10 in my tests).
- **The Eventstream data connection needs Copilot above 0.** With Copilot on 0, new connections fail and running ones show a warning.
- **Two limits for Real-Time Intelligence:** "Real-Time Intelligence" (Eventstream and more) and "Real-Time Intelligence – Eventhouse". For a stream, the Eventhouse needs about ten times more CU hours.
- **When the Eventhouse is blocked, the Eventstream keeps running** and keeps costing. The data is not lost, it comes in when the limit is higher again.
- **Pausing the source doesn't stop the Eventstream.** The flat charge runs until you delete it.
- **The bill changes for one to two days.**

## Links

- [On-demand billing overview (preview)](https://learn.microsoft.com/fabric/enterprise/on-demand-billing)
- [Understand on-demand billing meters and multipliers](https://learn.microsoft.com/fabric/enterprise/on-demand-billing-meters-multipliers)
- [Monitor on-demand billing usage](https://learn.microsoft.com/fabric/enterprise/on-demand-billing-monitor)
- Same test data as in [real-time-intelligence-kql-performance](../real-time-intelligence-kql-performance)
