# Materialized Lake Views: LEFT JOIN, lookup changes and refresh hints

**Does a materialized lake view (MLV) stay incremental when the lookup table changes? Tested with LEFT and INNER JOIN, with and without a refresh hint.**

💬 **Community discussion:** [MLV with LEFT JOIN falls back to full refresh when the lookup table changes](https://community.fabric.microsoft.com/discussions/ac_dataengineering/mlv-with-left-join-falls-back-to-full-refresh-when-the-lookup-table-changes/5456757)

The supported constructs table on Microsoft Learn says that any change to the right-side table of a
LEFT OUTER JOIN triggers a full refresh. This folder contains a notebook that tests what really
happens, including the 1:n case (key on the orders, change on the customers) and a deleted lookup row.

## Results

2,010,000 orders, 10,000 customers, optimal refresh on, on-demand lineage refresh (December 2026).

| Change | LEFT | INNER | LEFT + hint | INNER + hint |
|---|---|---|---|---|
| Append 10,000 orders | Incremental | Incremental | Incremental | Incremental |
| Update 100 orders (left side) | Full | Full | Incremental (100 rows) | Incremental (100 rows) |
| Update 1 customer (right side, 208 orders) | Full | Full | Incremental (208 rows) | Incremental (208 rows) |
| Delete 1 customer (right side, 207 orders) | Full | Full | Incremental (207 rows) | Incremental (207 rows) |

*Full* means a `WRITE` with mode `Overwrite`, and all rows show up as delete + insert in the MLV's
change data feed. *Incremental* means a `MERGE`, and only the affected rows show up in the change
data feed. The data was correct in all four MLVs.

**Takeaways**

- Without a refresh hint, every update or delete leads to a full refresh – with LEFT and INNER JOIN.
- With a refresh hint (`REFRESH_HINT ... UNIQUE (order_id)`), updates and deletes on both sides of
  the join were processed incrementally, also for the LEFT JOIN when matched rows turned into
  NULL-extended rows.
- The key doesn't have to be on the table that changes: one customer change only updated the
  orders of that customer.

## Files

| File | Content |
|---|---|
| `mlv_refresh_hint_test.ipynb` | Fabric notebook: creates the test data and four MLVs, runs four tests and shows the chosen refresh strategy per MLV |

## Test setup

| MLV | Join | Refresh hint |
|---|---|---|
| `orders_left` | LEFT | – |
| `orders_inner` | INNER | – |
| `orders_inner_hint` | INNER | `UNIQUE (order_id)` |
| `orders_left_hint` | LEFT | `UNIQUE (order_id)` |

The data is synthetic and generated with Spark (`range`, `rand()`), so no external source or license is involved.

## How to run it

1. **Create a schema-enabled lakehouse** (e.g. `mlv_lh`).
2. **Import the notebook** into your workspace (*Import → Notebook → From this computer*) and attach
   the lakehouse as **default lakehouse**.
3. Run the cells up to and including the key check. Wait until all four MLVs are created.
4. For each test: run the test cell **once**, then start a refresh in the lakehouse
   (*Materialized lake views → Manage → Run*, optimal refresh on), wait until it has finished and run
   the `evaluate()` cell.
5. Always run a refresh between two tests. Otherwise the changes end up in the same refresh.

## Cleanup

Run the last cell of the notebook to drop the MLVs and the test tables.

## Requirements

- Microsoft Fabric capacity
- A schema-enabled lakehouse with optimal refresh turned on (default)
- Refresh hints are in **preview**. Fabric doesn't validate the declared key, so check for
  duplicates and NULL keys yourself (the notebook does this).
