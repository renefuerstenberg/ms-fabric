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

## Gaps after a longer API outage (automatic)

FrequencyIngest and EnergyIngest cover only a short window on every run (30 min / 6 h), and
EnergyBackfill asks for its whole range in one request, which runs into the read timeout after a
long outage. GapFill closes such gaps by itself:

1. After every successful run, FrequencyIngest and EnergyIngest (public_power) save the time in a
   blob `last_ok_<stream>.json` (container `gapfill`) in the Function App's own storage account
   (`AzureWebJobsStorage`).
2. When the API answers again after a longer pause – frequency more than 60 min
   (`AUTOGAP_FREQ_MINUTES`), energy more than 6 h (`AUTOGAP_ENERGY_HOURS`) – the function creates a
   job `job-auto-<id>.json` for the missing range (at most 7 days back, `AUTOGAP_MAX_DAYS`).
   Log: `GapFill: frequency had no data from … to … – job created`.
3. GapFill runs every 5 minutes and loads the range chunk by chunk: public_power (6 h), cbpf and
   price (1 day), frequency (1 h). A failed chunk is skipped and tried again in the next run; after
   3 failed runs (`GAPFILL_MAX_ATTEMPTS`) it is given up and logged as error `giving up on this chunk`.
   Progress: `GapFill progress: auto frequency … – 30 of 54 chunks done`.
4. At the end the log says `GapFill complete` once. While a job is open, EnergyBackfill skips its
   runs, so both do not compete for the API rate limit.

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
