# energy-ingest – Azure Function App

Python Function App that polls the Energy-Charts API and sends the data to the Fabric
Eventstream *PowerMix Stream*. Full project documentation: [../Readme.md](../Readme.md).

| Function | Schedule (UTC) | Data |
|---|---|---|
| EnergyIngest | every 5 min | public_power, signal, cbpf |
| EnergyBackfill | every 3 h | public_power + cbpf (last 3 days), frequency (last 9 h) |
| EnergyPriceIngest | every 15 min | day-ahead prices DE-LU (today + tomorrow) |
| FrequencyIngest | every minute | grid frequency per second |
| GapFill | every 5 min | after a longer API outage: reloads the missing range in small chunks (range found automatically) |

## Run locally

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp local.settings.json.example local.settings.json   # add EVENTSTREAM_CONNECTION_STRING
func start
```

Start one function manually:

```bash
curl -X POST http://localhost:7071/admin/functions/EnergyBackfill \
     -H "Content-Type: application/json" -d '{}'
```

## Deploy

```bash
az login
func azure functionapp publish <function-app-name>
```

Then check **Function App → Log stream**, e.g.
`FrequencyIngest: 60 new second values sent (available until …)`.

## Settings

Only `EVENTSTREAM_CONNECTION_STRING` is required. All other settings have defaults in the
code – see `local.settings.json.example` and the table in [../Readme.md](../Readme.md#configuration-app-settings).

`local.settings.json` contains the connection string and must never be committed
(it is listed in `.gitignore`).

## During an API outage: pause and fallback

While the API fails, every request waits for the read timeout, twice. That is execution time you
pay for. The live functions (EnergyIngest, EnergyPriceIngest, FrequencyIngest) therefore do three things:

1. **Pause after a failed request.** The request is skipped for 10 minutes (`API_PAUSE_MINUTES`),
   then tried once. If it works, the pause ends. Requests with and without a time range are paused
   separately. Log: `request failed – paused until …`, `paused since … – skipped until …` and
   `answers again – pause ended`. The state is kept in blobs `pause-<endpoint>-range.json` /
   `-plain.json` in the same container as the GapFill state. `API_PAUSE_MINUTES` = `0` switches it off.
2. **Fallback without a time range.** If `public_power` or `cbpf` fails with a time range, EnergyIngest
   asks again without one (the API then returns today). Example (1 Jan 2027): requests with
   `start`/`end` ran into HTTP 504, the same request without a range answered at once. The live
   dashboard stays current; the rest is loaded later by GapFill or EnergyBackfill. The dashboard
   always shows the newest version of a value (`energy_latest`), so values from the fallback are
   replaced when the normal request works again.
   The request without a range only returns today (local time). The last 1–2 hours of the previous
   day, which the API had not published yet at midnight, never come that way (seen on 1 Jan 2027:
   20:45–23:00 UTC missing). Energy-Charts also corrects values of the previous day after midnight
   (same day: load at 11:00 UTC first 46,851 MW, later 38,059 MW on the website). So the first fallback
   of a day creates a GapFill job for the whole previous day (public_power and cbpf). Log:
   `came without a time range – job created`.
3. **Time budget.** EnergyIngest and EnergyBackfill start no new request after 120 s (`ENERGY_BUDGET_SECONDS`) and send
   what it has, instead of being stopped by the `functionTimeout` of 4 min.

GapFill and EnergyBackfill do not use the pause; they have their own rules (below). Nothing is lost:
the live functions fetch overlapping windows, and a longer gap becomes a GapFill job.

## Gaps after a longer API outage (automatic)

FrequencyIngest and EnergyIngest cover only a short window on every run (30 min / 6 h), and
EnergyBackfill asks for its whole range in one request, which runs into the read timeout after a
long outage. GapFill closes such gaps by itself:

1. After every run that sent data, FrequencyIngest and EnergyIngest save **how far the data goes**
   (`data_until` = newest real value received – for energy the newest `public_power` value that is
   not a forecast) in a blob `last_ok_<stream>.json` (container `gapfill`) in the Function App's own
   storage account (`AzureWebJobsStorage`). It is the time of the data, not the time of the request:
   if the API answers with old data or with errors, `data_until` does not move.
2. When new data arrives and the saved `data_until` is older than the start of the window this run
   asked for (frequency: last 30 min, energy: last 6 h), the values in between are missing. The
   function creates a job `job-auto-<id>.json` for exactly that range (at most 7 days back,
   `AUTOGAP_MAX_DAYS`), no matter how long the outage lasted. A job that an open job already
   covers is not created again.
   Log: `GapFill: energy data stopped at … and starts again at … – job created`.
3. GapFill runs every 5 minutes and loads the range chunk by chunk: public_power (6 h), cbpf and
   price (1 day), frequency (1 h). A failed chunk is skipped and tried again in the next run.
   - It only counts as a failed attempt if **other chunks of the same endpoint worked in the same
     run** – then the chunk itself is the problem. After 3 such attempts (`GAPFILL_MAX_ATTEMPTS`) it
     is given up (error `failed 3 times while the endpoint answered for other chunks`).
   - If the whole endpoint does not answer (API outage, HTTP 503/504), nothing is counted: after the
     first failed chunk of that endpoint GapFill skips it for the rest of the run, goes on with the
     other endpoints, and tries again in the next run – until the API is back. Only after 48 h (`GAPFILL_GIVEUP_HOURS`) a chunk
     is given up (error `still failing after 48 h`).
   - Several open jobs take turns: the job that waited longest comes first (`last_run`), so a job
     whose API does not answer cannot block the others (e.g. frequency gaps are filled while
     `public_power` is still down).
   - Jobs from before this rule: chunks that were given up after 3 failed runs are tried again
     once, and a job that was marked complete because of that is opened again.
   Progress: `GapFill progress: auto frequency … – 30 of 54 chunks done`.
   Example (Dec 2026): `public_power` stopped on 27 Dec 22:30, the API then answered with old data
   and later with HTTP 503 for three days. Counting the time of the request would have missed the
   part where only old data came back; counting the time of the data does not.
4. At the end the log says `GapFill complete` once. While a job for `public_power` or `cbpf` is open,
   EnergyBackfill skips its runs, so both do not compete for the API rate limit. Open frequency jobs
   do not stop it, so late corrections of the energy data still arrive. EnergyBackfill uses the pause
   of the live functions: while requests with a time range are paused, it skips them.

Old state files from before this change only hold `at` (time of the last successful request).
They are read with a safety margin (energy 3 days, frequency 1 hour earlier) and then replaced by the
new format; reloading a bit more is harmless because duplicates are removed.

Nothing has to be done by hand. All instances share the state through the blobs – Flex Consumption
runs the timers on changing instances. If the storage cannot be reached
(`GapFill: storage not usable`), the automatic detection is off. Switch it off on purpose with
`AUTOGAP_ENABLED` = `false`.

**Manual range (special cases):** set `GAPFILL_FROM` and `GAPFILL_TO` (UTC, e.g. `2026-12-23T23:00Z` /
`2026-12-27T06:00Z`), optional `GAPFILL_ENDPOINTS` (e.g. `frequency`). It is handled like an automatic
job and logs `GapFill complete` once; the settings can stay or be removed afterwards. Without storage
its progress is kept in `/tmp` per instance.

Other settings: `GAPFILL_ENERGY_HOURS`, `GAPFILL_FREQ_HOURS` (chunk size), `GAPFILL_BUDGET_SECONDS`
(time per run, default 150 s), `HTTP_READ_TIMEOUT` (e.g. `60` while the API is slow). A new chunk is
only started if a slow request (2 attempts x `HTTP_READ_TIMEOUT`) still fits into the
`functionTimeout` of 4 min.
