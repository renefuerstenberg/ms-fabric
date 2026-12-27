# energy-ingest – Azure Function App

Python Function App that polls the Energy-Charts API and sends the data to the Fabric
Eventstream *PowerMix Stream*. Full project documentation: [../Readme.md](../Readme.md).

| Function | Schedule (UTC) | Data |
|---|---|---|
| EnergyIngest | every 5 min | public_power, signal, cbpf |
| EnergyBackfill | every 3 h | public_power + cbpf (last 3 days), frequency (last 9 h) |
| EnergyPriceIngest | every 15 min | day-ahead prices DE-LU (today + tomorrow) |
| FrequencyIngest | every minute | grid frequency per second |
| GapFill | every 5 min | only while `GAPFILL_FROM`/`GAPFILL_TO` are set: reloads a fixed range in small chunks |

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

## Close a gap after a longer API outage

EnergyBackfill always counts back from now and asks for the whole range in one request.
After an outage of several days that runs into the read timeout. Use GapFill instead:

1. Find the gap (UTC), e.g. with a count per day in `energy_raw` and `frequency_raw`.
2. Set the app settings `GAPFILL_FROM` and `GAPFILL_TO`, e.g. `2026-12-23T23:00Z` and `2026-12-27T06:00Z`.
   Optional while the API is slow: `HTTP_READ_TIMEOUT` = `60`.
3. GapFill runs every 5 minutes and loads public_power (6 h), cbpf and price (1 day) and
   frequency (1 h) chunk by chunk. A failed chunk is skipped and tried again in the next run; after 3 failed runs (`GAPFILL_MAX_ATTEMPTS`) it is given up and logged as error `giving up on this chunk` – check those ranges afterwards. Progress shows in the log: `GapFill progress: 30 of 94 chunks done`.
4. When the log says `GapFill complete`, EnergyBackfill starts again by itself. Optional: delete `GAPFILL_FROM` and `GAPFILL_TO` (and `HTTP_READ_TIMEOUT`).

Optional: `GAPFILL_ENDPOINTS` (e.g. `frequency` if the energy data is already complete),
`GAPFILL_ENERGY_HOURS`, `GAPFILL_FREQ_HOURS` (chunk size), `GAPFILL_BUDGET_SECONDS` (time per run, default 150 s).
A new chunk is only started if a slow request (2 attempts x `HTTP_READ_TIMEOUT`) still fits into the
`functionTimeout` of 4 min. Progress is kept in a blob (container `gapfill`) in the Function App's own storage account
(`AzureWebJobsStorage`), so all instances share it – Flex Consumption runs the timer on changing instances.
If the storage cannot be reached, a file in `/tmp` is used per instance. While GapFill is not complete,
EnergyBackfill skips its runs, so both do not compete for the API rate limit. After `GapFill complete`
nothing more happens; removing the settings is optional.
