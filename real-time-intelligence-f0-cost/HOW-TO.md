# How to run the F0 test yourself

A step-by-step guide. Plan about one hour of work, spread over four days.
The whole test cost me less than 20 € (see [results/results.md](results/results.md)).

> **Before you start:** On-demand billing and F0 are in preview. Menus and limits can change.
> You pay for what you use. Set the spend limits and a budget **before** you create anything.

---

## 0. What you need

- An Azure subscription where you can create resources
- Fabric admin rights (to open the Fabric admin portal)
- The Microsoft Fabric Capacity Metrics app, **updated** (older versions have no page "On-demand Compute")

---

## 1. Check your quota

1. Azure portal → search **Quotas** → **Microsoft Fabric**.
2. Pick your region and look at:
   - **On-demand enabled capacities**: must be at least 1
   - **Real-Time Intelligence - Eventhouse On-demand CU hours per day**
   - **OneLake On-demand CU hours per day**
   - **Real-Time Intelligence On-demand CU hours per day** (only for step 8)
3. If the values are **0**, request an increase or use another region.
   In my test Germany West Central was 0 everywhere, Sweden Central had 384 CU hours per category.

---

## 2. Create the F0 capacity

1. Azure portal → **Create a resource** → **Microsoft Fabric**.
2. Choose a resource group (I used a new one, only for this test), a name and the region from step 1.
3. Size: **F0**.
4. Create. The capacity costs nothing while nothing runs on it.

---

## 3. Set the spend limits – before anything else

A new F0 allows the **full quota in every category** (in my case 384 CU hours per day, OneLake 100,000).

1. Fabric → **Settings** (gear) → **Admin portal** → **Capacity settings** → tab **Fabric capacity**.
2. Click your F0 capacity → **Details** → expand **On-demand billing (Preview)**.
3. For each category click the **gear icon** and enter the **24-hour compute limit** in CU hours:

| Category | Limit for days 1–3 | Limit for day 4 (stream) |
|---|---|---|
| Real-Time Intelligence – Eventhouse | 48 | **72 or more** |
| OneLake | 24 | 24 |
| Copilot | 0 | **2** (needed for the Eventstream data connection!) |
| Real-Time Intelligence | 0 | 48 |
| all other categories | 0 | 0 |

Notes:
- You can't switch a category off on F0. The limit is your only control.
- A limit of 0 rejects new operations of that category.
- A change takes a few minutes (4 to more than 10 in my tests).
- The limit is checked every five minutes against the last 24 hours. It is **not** a billing cap.

---

## 4. Add an Azure budget

Azure portal → your resource group → **Budgets** → **Add**.
I used 20 € per month with alerts at 50, 80 and 100 %.

---

## 5. Workspace and Eventhouse

1. Fabric → **Workspaces** → **New workspace**, license mode **Fabric capacity**, pick your F0 capacity.
2. In the workspace: **New item** → **Eventhouse**. A KQL database with the same name is created.
3. Open the database → **Explore your data** or create a **KQL queryset**.

---

## 6. Day 1 – load the data

Open [Fabric/01_setup_and_load.kql](Fabric/01_setup_and_load.kql) in the KQL queryset.

1. Run the blocks **one by one**: select a block, then **Run**.
   - Section 1: create the three tables
   - Section 2: load Products and Users, then check the counts
   - Section 3: create the function `GenShopEvents(k)`
2. Run the **10 load commands** one after the other. Each takes about 4 to 5 minutes.
   Don't run them as one script: my script lost the client connection after about 33 minutes.
3. Check progress with the `.show commands` query in the file.
4. Run section 4. Expected:
   - 100,000,000 rows, 2026-08-18 to 2026-11-15
   - about 2.5 million purchases
   - about 14 GB, 18 extents

Note the start and end time. You need it to find the CU hours in the Metrics app.

---

## 7. Day 2 and 3 – idle and queries

**Day 2:** don't touch the Eventhouse for a full day. No queries, don't open the database.

**Day 3:** open [Fabric/02_queries.kql](Fabric/02_queries.kql).
1. Run every query A–D **five times**.
2. Run the median query at the end of the file. It reads the times from `.show queries`.
3. Note the start and end time.

---

## 8. Day 4 – stream for 24 hours (optional)

1. Set the limits for day 4 from the table in step 3. **Wait 10 minutes.**
2. Workspace → **New item** → **Eventstream**.
3. Source: **Sample data** → **Bicycles**.
4. Destination: **Eventhouse** → **Direct ingestion** → your database → new table `Bicycles`.
   Give the data connection a **name** in the dialog. If you don't, it gets an ID as its name.
5. Publish and note the start time.
6. If the connection fails with "Failed to create data connection":
   check that **Copilot** is above 0, delete the half-created destination, drop the new table, wait a few minutes and try again.
7. After 24 hours: pause the source and note the time. Pausing does **not** stop the flat Eventstream charge – delete the Eventstream when you are done.
8. Run [Fabric/03_stream_checks.kql](Fabric/03_stream_checks.kql). Expected: 36,000 rows per hour (10 events per second).

What to expect: the Eventhouse needs about 2.2 CU hours **every hour** while data comes in. With a limit of 48 it is blocked after about 21 hours. The Eventstream keeps running, and the Eventhouse catches up when the limit is higher again.

---

## 9. Compare the numbers

**Capacity Metrics app** → page **On-demand Compute** → your F0 capacity.
- Hover over a **single bar** to see the CU hours of one hour and one item (there is also a comparison tooltip, don't use that one).
- Times are in your local time.

**Azure Cost Management** → your resource group → **Cost analysis**.
- View: **Accumulated costs**, Granularity **Daily**, Group by **Meter**, then **Table**.
- **Download** as CSV.
- Wait **one to two days**: the values of a day still change.

To get the price per CU hour of your region, open the Azure Retail Prices API in the browser (change the region) and look for the meters "Eventhouse OD On-Demand Usage CU" and "Eventstream … OD On-Demand Usage CU":

```
https://prices.azure.com/api/retail/prices?currencyCode='EUR'&$filter=armRegionName eq 'swedencentral' and productName eq 'Fabric Capacity'
```

CU hours = cost ÷ price per CU hour.

---

## 10. Clean up

1. Delete the Eventstream.
2. Set all limits back (Eventhouse 48 or 0, everything else 0).
3. If you don't need the data anymore: delete the workspace or the Eventhouse. Storage costs about 0.11 € per day for 14 GB.
4. Delete the F0 capacity and the budget if you don't need them.
