"""
EnergyIngest – Azure Functions app (Python, programming model v2)

Pulls German power-grid data from the Energy-Charts API v2 (Fraunhofer ISE)
and sends it as JSON events to a Microsoft Fabric Eventstream (custom
endpoint, Event Hubs protocol). The Eventstream routes the events into the
Eventhouse eh_1 (tables energy_raw and frequency_raw).

Functions in this app (all timer triggers, schedules in UTC):
  - EnergyIngest       every 5 min   public_power, signal, cbpf
  - EnergyBackfill     every 3 h     reloads public_power + cbpf (last ENERGY_BACKFILL_DAYS)
                                     and frequency (last 9 h) to pick up late
                                     corrections and close gaps
  - EnergyPriceIngest  every 15 min  day-ahead prices DE-LU (today + tomorrow)
  - FrequencyIngest    every minute  grid frequency, 1 value per second
  - GapFill            every 5 min   after a longer API outage: reloads the missing
                                     range in small chunks. The range is detected
                                     automatically (or set via GAPFILL_FROM/GAPFILL_TO)

API endpoints used:
  - /v2/public_power  Net public power generation per source (MW, 15-min grid)
  - /v2/signal        Renewable share of load + traffic light incl. forecast
  - /v2/cbpf          Cross-border physical flows per neighbor country (GW)
  - /v2/price         Day-ahead price per bidding zone (EUR/MWh)
  - /v2/frequency     Grid frequency, measured in Freiburg (Hz, 1 s)

Rate limit according to the API: 2 requests/min per endpoint (signal 20/min).
HTTP 429 responses carry a Retry-After header, which is honored.
During an API outage the live functions pause a failing request for
API_PAUSE_MINUTES (see fetch_live), and EnergyIngest stops starting new
requests after ENERGY_BUDGET_SECONDS, so runs stay short and cheap.

Every single value becomes one event (long format). Deduplication of later
API corrections happens in the Eventhouse (materialized views energy_latest
and frequency_1s).

Data source: Energy-Charts.info, license CC BY 4.0.
Prices DE-LU: Bundesnetzagentur | SMARD.de, license CC BY 4.0.
"""

import hashlib
import json
import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import azure.functions as func
import requests
from azure.eventhub import EventData, EventHubProducerClient

app = func.FunctionApp()

# Suppress the verbose connection logs of the Event Hubs SDK
logging.getLogger("azure").setLevel(logging.WARNING)

API_BASE_URL = "https://api.energy-charts.info"
COUNTRY = os.getenv("ENERGY_COUNTRY", "de")
# How far back every EnergyIngest run queries. Chosen generously so that
# quarter-hours filled in or corrected later are picked up again.
LOOKBACK_HOURS = int(os.getenv("ENERGY_LOOKBACK_HOURS", "6"))
# EnergyIngest starts no new request after this many seconds (functionTimeout is 240 s)
ENERGY_BUDGET_SECONDS = int(os.getenv("ENERGY_BUDGET_SECONDS", "120"))
# (connect, read) in seconds – a hanging API connection must never block a run.
# HTTP_READ_TIMEOUT can be raised for a while if the API is slow (e.g. after an outage).
HTTP_TIMEOUT = (10, int(os.getenv("HTTP_READ_TIMEOUT", "25")))
MAX_RETRY_AFTER_SECONDS = 60  # Longer waits are skipped until the next run
USER_AGENT = "EnergyIngest/1.0 (Fabric RTI)"
LOCAL_TZ = ZoneInfo("Europe/Berlin")  # The API's day format refers to local time

# Endpoint -> type of time range
#   "timestamp": start/end as ISO timestamp (UTC)
#   "days":      start/end in day format (YYYY-MM-DD, local time) – cbpf
#                currently returns HTTP 500 for ISO timestamps
#   "none":      no time range (API returns today, or today + forecast)
ENDPOINTS = {
    "public_power": "timestamp",
    "signal": "none",
    "cbpf": "days",
}


# ---------------------------------------------------------------------------
# HTTP request with 429 / Retry-After handling
# ---------------------------------------------------------------------------
# Whether the last fetch_api call of this thread ended with errors/timeouts. Per thread,
# because the Python worker can run several timer functions at the same time.
_fetch_state = threading.local()


def last_fetch_failed() -> bool:
    return getattr(_fetch_state, "failed", False)


def fetch_api(session: requests.Session, endpoint: str, params: dict,
              attempts: int = 2) -> dict | None:
    """Calls a v2 endpoint. Returns None if no data is available or the
    request was not possible in this run. After the call, last_fetch_failed()
    says whether it failed (server/network errors), not just "no data"."""
    _fetch_state.failed = False
    url = f"{API_BASE_URL}/v2/{endpoint}"

    for attempt in range(1, attempts + 1):
        try:
            response = session.get(url, params=params, timeout=HTTP_TIMEOUT)
        except requests.RequestException as error:
            logging.warning("Network error for %s (attempt %d): %s", endpoint, attempt, error)
            time.sleep(5)
            continue

        if response.status_code == 200:
            return response.json()

        if response.status_code == 404:
            logging.info("No data for %s with %s", endpoint, params)
            return None

        if response.status_code == 429:
            wait = _retry_after_seconds(response)
            if wait > MAX_RETRY_AFTER_SECONDS:
                logging.warning("%s: rate limit, Retry-After %ds – skipping until next run",
                                endpoint, wait)
                return None
            logging.info("%s: rate limit, waiting %ds (attempt %d)", endpoint, wait, attempt)
            time.sleep(wait)
            continue

        if 500 <= response.status_code < 600:
            logging.warning("%s: server error %d (attempt %d)", endpoint, response.status_code, attempt)
            time.sleep(5)
            continue

        # 400/422 etc.: parameter error, retrying will not help
        logging.error("%s: HTTP %d – %s", endpoint, response.status_code, response.text[:300])
        return None

    logging.error("%s: request failed after retries", endpoint)
    _fetch_state.failed = True
    return None


def _retry_after_seconds(response: requests.Response) -> int:
    value = response.headers.get("Retry-After", "")
    try:
        return max(1, int(float(value)))
    except ValueError:
        return 30  # Fallback if the header is missing or contains a date


# ---------------------------------------------------------------------------
# Conversion: v2 envelope -> events in long format
# ---------------------------------------------------------------------------
def _to_utc_iso(timestamp: str) -> str:
    """ISO 8601 with offset (local time) -> UTC in the format ...Z."""
    dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def envelope_to_events(envelope: dict) -> list[dict]:
    """Flattens a v2 response: one event per (timestamp, series) with a value."""
    endpoint = envelope.get("endpoint", "")
    country = envelope.get("country") or COUNTRY
    default_unit = envelope.get("unit")
    generated_at = _to_utc_iso(envelope["generated_at"])
    generated_dt = datetime.fromisoformat(generated_at.replace("Z", "+00:00"))

    series_by_id = {s["id"]: s for s in envelope.get("series", [])}

    events = []
    for record in envelope.get("data", []):
        ts = _to_utc_iso(record["timestamp"])
        ts_dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        for series_id, value in (record.get("values") or {}).items():
            if value is None:
                continue  # not available yet – will arrive in a later run
            series = series_by_id.get(series_id, {})
            events.append({
                "endpoint": endpoint,
                "country": country,
                "ts": ts,
                "series_id": series_id,
                "series_name": series.get("name", series_id),
                "value": float(value),
                "unit": series.get("unit") or default_unit,
                "is_forecast": ts_dt > generated_dt,
                "generated_at": generated_at,
            })
    return events


# ---------------------------------------------------------------------------
# Sending to the Fabric Eventstream
# ---------------------------------------------------------------------------
def send_to_eventstream(events: list[dict]) -> int:
    if not events:
        return 0

    producer = EventHubProducerClient.from_connection_string(
        conn_str=os.environ["EVENTSTREAM_CONNECTION_STRING"],
        # The event hub name is already included as EntityPath in the connection string
        # Limited retries so a run fails fast instead of hanging (functionTimeout in host.json)
        retry_total=3,
        retry_backoff_factor=0.8,
        retry_backoff_max=10,
    )
    sent = 0
    with producer:
        batch = producer.create_batch()
        for event in events:
            data = EventData(json.dumps(event))
            try:
                batch.add(data)
            except ValueError:
                # Batch full -> send it and start a new one
                producer.send_batch(batch, timeout=60)
                sent += len(batch)
                batch = producer.create_batch()
                batch.add(data)
        if len(batch) > 0:
            producer.send_batch(batch, timeout=60)
            sent += len(batch)
    return sent


# ---------------------------------------------------------------------------
# Pause after a failed request (live functions only)
# ---------------------------------------------------------------------------
# During an API outage every request waits for the read timeout, twice. For
# FrequencyIngest (every minute) that is most of the execution time we pay for.
# After a failed request, the live functions therefore skip that request for
# API_PAUSE_MINUTES and then try it once (one attempt). If it works, the pause
# ends. Requests with and without a time range are paused separately, because
# the API can fail for one and still answer the other. The state is kept in the
# same storage as the GapFill state, so all instances share it. GapFill and
# EnergyBackfill do not use the pause; they have their own rules.
# Nothing is lost: the live functions fetch overlapping windows, and a longer
# gap becomes a GapFill job automatically.
API_PAUSE_MINUTES = int(os.getenv("API_PAUSE_MINUTES", "10"))  # 0 = no pause


def fetch_live(session: requests.Session, endpoint: str, params: dict) -> dict | None:
    """fetch_api with a pause after a failed request (see above)."""
    if API_PAUSE_MINUTES <= 0:
        return fetch_api(session, endpoint, params)
    name = f"pause-{endpoint}-{'range' if 'start' in params else 'plain'}.json"
    state = _read_state(name) or {}
    now = datetime.now(timezone.utc)
    until = state.get("until")
    if until and now < _parse_utc(until):
        logging.info("%s (%s): paused since %s after failed requests – skipped until %s",
                     endpoint, "with time range" if "start" in params else "without time range",
                     state.get("since"), until)
        return None
    envelope = fetch_api(session, endpoint, params, attempts=1 if until else 2)
    if last_fetch_failed():
        since = state.get("since") or now.strftime("%Y-%m-%dT%H:%M:%SZ")
        new_until = (now + timedelta(minutes=API_PAUSE_MINUTES)).strftime("%Y-%m-%dT%H:%M:%SZ")
        _write_state(name, {"since": since, "until": new_until})
        logging.warning("%s (%s): request failed – paused until %s (failing since %s)",
                        endpoint, "with time range" if "start" in params else "without time range",
                        new_until, since)
    elif until:
        _write_state(name, {})
        logging.warning("%s (%s): answers again – pause ended (failing since %s)",
                        endpoint, "with time range" if "start" in params else "without time range",
                        state.get("since"))
    return envelope


# ---------------------------------------------------------------------------
# EnergyIngest – main timer function (every 5 minutes)
# ---------------------------------------------------------------------------
# Second 30 instead of 0 so the run does not collide with the OpenSky function.
@app.timer_trigger(schedule="30 */5 * * * *", arg_name="timer",
                   run_on_startup=False, use_monitor=True)
def EnergyIngest(timer: func.TimerRequest) -> None:
    if timer.past_due:
        logging.warning("EnergyIngest is running late")

    now = datetime.now(timezone.utc)
    start = (now - timedelta(hours=LOOKBACK_HOURS)).strftime("%Y-%m-%dT%H:%MZ")
    end = now.strftime("%Y-%m-%dT%H:%MZ")
    # Day format in local time: always yesterday + today. cbpf is sometimes
    # published 5 h+ late, so the late part of the previous day is not lost.
    today = now.astimezone(LOCAL_TZ).date()
    start_day = (today - timedelta(days=1)).isoformat()
    end_day = today.isoformat()

    all_events: list[dict] = []
    power_until = None   # newest real public_power value in this run
    started = time.monotonic()

    def in_budget(what: str) -> bool:
        # A request can take up to 2 x (connect + read timeout) + pauses. A new one is
        # only started while that still fits into functionTimeout (240 s) – the run
        # then sends what it has instead of being stopped by the host.
        if time.monotonic() - started <= ENERGY_BUDGET_SECONDS:
            return True
        logging.warning("EnergyIngest: time budget of %d s used up – %s skipped in this run",
                        ENERGY_BUDGET_SECONDS, what)
        return False

    with requests.Session() as session:
        session.headers["User-Agent"] = USER_AGENT
        for endpoint, range_type in ENDPOINTS.items():
            params = {"country": COUNTRY}
            if range_type == "timestamp":
                params.update({"start": start, "end": end})
            elif range_type == "days":
                params.update({"start": start_day, "end": end_day})

            if not in_budget(endpoint):
                continue
            envelope = fetch_live(session, endpoint, params)
            if envelope is None and range_type != "none" and in_budget(f"{endpoint} (today)"):
                # Fallback: the same request without a time range (the API then returns
                # today). During an outage, requests with a time range can fail while this
                # one still works. Values outside today are fetched again later by the next
                # normal run, EnergyBackfill or an automatic GapFill job.
                logging.warning("%s: request for %s..%s failed or paused – falling back to today",
                                endpoint, *((start, end) if range_type == "timestamp"
                                            else (start_day, end_day)))
                envelope = fetch_live(session, endpoint, {"country": COUNTRY})
                if envelope is not None:
                    note_fallback(endpoint, today)
            if envelope is None:
                continue
            if envelope.get("deprecated"):
                logging.warning("Endpoint %s is marked as deprecated", endpoint)

            events = envelope_to_events(envelope)
            if endpoint == "public_power":
                actual = [e["ts"] for e in events if not e["is_forecast"]]
                if actual:
                    power_until = _parse_utc(max(actual))
            logging.info("%s: %d values (available until %s)",
                         endpoint, len(events), envelope.get("available_until"))
            all_events.extend(events)

    sent = send_to_eventstream(all_events)
    note_data("energy", power_until, now - timedelta(hours=LOOKBACK_HOURS))
    logging.info("EnergyIngest finished: %d events sent to Eventstream", sent)


# ---------------------------------------------------------------------------
# EnergyBackfill – reload for late corrections (every 3 hours)
# ---------------------------------------------------------------------------
# Energy-Charts keeps correcting public_power values for many hours after
# the first publication (measured: corrections beyond 6 h). EnergyIngest only
# covers the last ENERGY_LOOKBACK_HOURS, so this function reloads the last
# BACKFILL_DAYS days completely every 3 hours. energy_latest automatically
# takes the newest version (higher generated_at).
# It also reloads the grid frequency of the last FREQ_BACKFILL_HOURS hours
# to close gaps caused by restarts or outages of FrequencyIngest.
BACKFILL_DAYS = int(os.getenv("ENERGY_BACKFILL_DAYS", "3"))
BACKFILL_ENDPOINTS = ["public_power", "cbpf"]


# Minute 2, second 45: not at the same time as EnergyIngest (minute 0/5, second 30)
@app.timer_trigger(schedule="45 2 */3 * * *", arg_name="timer",
                   run_on_startup=False, use_monitor=True)
def EnergyBackfill(timer: func.TimerRequest) -> None:
    if timer.past_due:
        logging.warning("EnergyBackfill is running late")
    if gapfill_active(BACKFILL_ENDPOINTS):
        # Do not compete with GapFill for the API rate limit; GapFill loads the range anyway.
        # Open frequency jobs do not stop it, so late corrections of the energy data still arrive.
        logging.info("EnergyBackfill skipped – a GapFill job for energy data is still open")
        return

    today = datetime.now(timezone.utc).astimezone(LOCAL_TZ).date()
    start_day = (today - timedelta(days=BACKFILL_DAYS - 1)).isoformat()
    end_day = today.isoformat()

    all_events: list[dict] = []
    started = time.monotonic()
    with requests.Session() as session:
        session.headers["User-Agent"] = USER_AGENT
        for endpoint in BACKFILL_ENDPOINTS:
            if time.monotonic() - started > ENERGY_BUDGET_SECONDS:
                logging.warning("EnergyBackfill: time budget used up – %s skipped", endpoint)
                continue
            params = {"country": COUNTRY, "start": start_day, "end": end_day}
            # fetch_live: while requests with a time range are paused, skip instead of
            # waiting for the timeout (would not fit into functionTimeout for all three)
            envelope = fetch_live(session, endpoint, params)
            if envelope is None:
                logging.warning("EnergyBackfill: %s %s..%s failed – next attempt in 3 h",
                                endpoint, start_day, end_day)
                continue
            events = envelope_to_events(envelope)
            logging.info("EnergyBackfill %s: %d values (%s..%s)",
                         endpoint, len(events), start_day, end_day)
            all_events.extend(events)

        # Reload the grid frequency of the last hours (repairs longer outages)
        if time.monotonic() - started > ENERGY_BUDGET_SECONDS:
            logging.warning("EnergyBackfill: time budget used up – frequency skipped")
            sent = send_to_eventstream(all_events)
            logging.info("EnergyBackfill finished: %d events sent to Eventstream", sent)
            return
        now = datetime.now(timezone.utc)
        params = {"region": FREQ_REGION,
                  "start": (now - timedelta(hours=FREQ_BACKFILL_HOURS)).strftime("%Y-%m-%dT%H:%MZ"),
                  "end": now.strftime("%Y-%m-%dT%H:%MZ")}
        envelope = fetch_live(session, "frequency", params)
        if envelope is None:
            logging.warning("EnergyBackfill: frequency failed – next attempt in 3 h")
        else:
            events = _frequency_events(envelope)
            logging.info("EnergyBackfill frequency: %d second values (last %d h)",
                         len(events), FREQ_BACKFILL_HOURS)
            all_events.extend(events)

    sent = send_to_eventstream(all_events)
    logging.info("EnergyBackfill finished: %d events sent to Eventstream", sent)


# ---------------------------------------------------------------------------
# EnergyPriceIngest – day-ahead electricity prices (every 15 minutes)
# ---------------------------------------------------------------------------
# Exchange price of the day-ahead auction (EPEX) in EUR/MWh, 15-min grid.
# Tomorrow's prices are published daily at around 13:00 local time, so
# today + tomorrow is queried every 15 minutes – once the auction result is
# published, tomorrow's prices are in the Eventhouse at most 15 minutes later.
# License DE-LU: CC BY 4.0, Bundesnetzagentur | SMARD.de
BIDDING_ZONE = os.getenv("ENERGY_BIDDING_ZONE", "DE-LU")


# Minute 1/16/31/46, second 15: offset from EnergyIngest and EnergyBackfill
@app.timer_trigger(schedule="15 1/15 * * * *", arg_name="timer",
                   run_on_startup=False, use_monitor=True)
def EnergyPriceIngest(timer: func.TimerRequest) -> None:
    if timer.past_due:
        logging.warning("EnergyPriceIngest is running late")

    today = datetime.now(timezone.utc).astimezone(LOCAL_TZ).date()
    tomorrow = today + timedelta(days=1)

    with requests.Session() as session:
        session.headers["User-Agent"] = USER_AGENT
        # /price has no "country" parameter but the bidding zone "bzn"
        envelope = fetch_live(session, "price",
                              {"bzn": BIDDING_ZONE, "start": today.isoformat(),
                               "end": tomorrow.isoformat()})
        if envelope is None:
            logging.warning("EnergyPriceIngest: request today+tomorrow failed – falling back to today")
            envelope = fetch_live(session, "price", {"bzn": BIDDING_ZONE})
        if envelope is None:
            return

    events = envelope_to_events(envelope)
    for event in events:
        event["endpoint"] = "price"
        # Auction results are fixed prices, not a forecast
        event["is_forecast"] = False
    logging.info("EnergyPriceIngest: %d prices (available until %s, license: %s)",
                 len(events), envelope.get("available_until"), envelope.get("license"))

    sent = send_to_eventstream(events)
    logging.info("EnergyPriceIngest finished: %d events sent to Eventstream", sent)


# ---------------------------------------------------------------------------
# FrequencyIngest – grid frequency in seconds (every minute)
# ---------------------------------------------------------------------------
# Grid frequency of the Continental European synchronous grid, measured at
# Fraunhofer ISE in Freiburg, 1 value per second (Hz). Queried every minute
# with an overlapping window (default 30 min). Every second already sent is
# remembered in the instance's memory and skipped; seconds that the API
# delivers late are therefore still captured. After a restart the whole
# window is sent again – duplicates are removed by frequency_1s.
# Longer outages are repaired by EnergyBackfill (last 9 h, every 3 h) and,
# longer ones by an automatic GapFill job (see GapFill).
# 9 h: an API outage of up to ~6 h is closed automatically by the next run.
# Note: the source itself has a short gap (null values) every day shortly
# before midnight UTC; those seconds are never published and cannot be loaded.
FREQ_REGION = os.getenv("FREQUENCY_REGION", "DE-Freiburg")
FREQ_WINDOW_MINUTES = int(os.getenv("FREQUENCY_WINDOW_MINUTES", "30"))
FREQ_BACKFILL_HOURS = int(os.getenv("FREQUENCY_BACKFILL_HOURS", "9"))
_freq_sent: set[str] = set()


def _frequency_events(envelope: dict) -> list[dict]:
    """v2 response of /frequency -> events in the standard format (endpoint=frequency)."""
    events = []
    for event in envelope_to_events(envelope):
        event["endpoint"] = "frequency"
        event["is_forecast"] = False
        event["unit"] = event.get("unit") or "Hz"
        events.append(event)
    return events


# Every minute, second 50: offset from the other functions
@app.timer_trigger(schedule="50 * * * * *", arg_name="timer",
                   run_on_startup=False, use_monitor=True)
def FrequencyIngest(timer: func.TimerRequest) -> None:
    now = datetime.now(timezone.utc)
    window_start = now - timedelta(minutes=FREQ_WINDOW_MINUTES)
    start = window_start.strftime("%Y-%m-%dT%H:%MZ")
    end = (now + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%MZ")

    with requests.Session() as session:
        session.headers["User-Agent"] = USER_AGENT
        envelope = fetch_live(session, "frequency",
                              {"region": FREQ_REGION, "start": start, "end": end})
    if envelope is None:
        return

    all_freq = _frequency_events(envelope)
    events = [e for e in all_freq if e["ts"] not in _freq_sent]

    sent = send_to_eventstream(events)
    note_data("frequency", _parse_utc(max(e["ts"] for e in all_freq)) if all_freq else None,
              window_start)
    _freq_sent.update(e["ts"] for e in events)
    # Limit the in-memory cache to the current window
    cutoff = (window_start - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    _freq_sent.difference_update({t for t in _freq_sent if t < cutoff})
    logging.info("FrequencyIngest: %d new second values sent (available until %s)",
                 sent, envelope.get("available_until"))


# ---------------------------------------------------------------------------
# GapFill – reload a time range after a longer outage (every 5 minutes)
# ---------------------------------------------------------------------------
# EnergyBackfill always counts back from "now" and asks for the whole range in
# one request – after a long outage that runs into the read timeout. GapFill
# loads a range ("job") in small chunks:
#   public_power   GAPFILL_ENERGY_HOURS (default 6 h) per request
#   cbpf, price    one local day per request
#   frequency      GAPFILL_FREQ_HOURS (default 1 h) per request
# Jobs come from two sources:
#   - automatic: FrequencyIngest and EnergyIngest save how far the data goes
#     ("data_until" = newest real value received, not the time of the request)
#     in the Function App storage. Each run only fetches a short window
#     (frequency: last FREQUENCY_WINDOW_MINUTES, energy: last ENERGY_LOOKBACK_HOURS).
#     When new data arrives and the saved data_until is older than the start of
#     that window, the values in between are missing – they create a job for
#     exactly that range. An API that answers with old data (or not at all) does
#     not move data_until, so it does not matter how long the outage lasts.
#     No manual step is needed.
#   - manual: GAPFILL_FROM and GAPFILL_TO (UTC, e.g. 2026-12-23T23:00Z), only
#     for special cases.
# Every chunk is sent right away; a failed chunk is skipped and tried again in
# the next run and given up after GAPFILL_MAX_ATTEMPTS runs. A run stops after
# GAPFILL_BUDGET_SECONDS and the next run continues. Progress is kept in blobs
# (container "gapfill") in the Function App's own storage account
# (AzureWebJobsStorage), so all instances share it – Flex Consumption runs the
# timers on changing instances. Without storage, automatic jobs are off and a
# manual job keeps its progress in /tmp (per instance). Duplicates are removed
# by energy_latest and frequency_1s. While a job for public_power or cbpf is open,
# EnergyBackfill pauses (open frequency jobs do not stop it).
GAPFILL_FROM = os.getenv("GAPFILL_FROM", "").strip()
GAPFILL_TO = os.getenv("GAPFILL_TO", "").strip()
GAPFILL_ENERGY_HOURS = int(os.getenv("GAPFILL_ENERGY_HOURS", "6"))
GAPFILL_FREQ_HOURS = int(os.getenv("GAPFILL_FREQ_HOURS", "1"))
GAPFILL_BUDGET_SECONDS = int(os.getenv("GAPFILL_BUDGET_SECONDS", "150"))
GAPFILL_MAX_ATTEMPTS = int(os.getenv("GAPFILL_MAX_ATTEMPTS", "3"))
# A failed chunk only counts as an attempt if another chunk of the same endpoint worked in
# the same run (then the chunk itself is the problem). If the whole endpoint does not answer,
# it is an API outage: GapFill keeps trying, but gives up after GAPFILL_GIVEUP_HOURS.
GAPFILL_GIVEUP_HOURS = int(os.getenv("GAPFILL_GIVEUP_HOURS", "48"))
# Endpoints of a manual job, e.g. "frequency" if the energy data is already complete
GAPFILL_ENDPOINTS = {e.strip() for e in os.getenv("GAPFILL_ENDPOINTS", "public_power,cbpf,price,frequency").split(",") if e.strip()}
# Automatic jobs. FrequencyIngest covers the last 30 min on every run, EnergyIngest
# the last ENERGY_LOOKBACK_HOURS – a shorter pause closes by itself.
AUTOGAP_ENABLED = os.getenv("AUTOGAP_ENABLED", "true").strip().lower() not in ("false", "0", "no")
AUTOGAP_MAX_DAYS = int(os.getenv("AUTOGAP_MAX_DAYS", "7"))  # longest range an automatic job reloads
# Endpoints per stream, and how far back to start when only the old state format
# ({"at": time of the last successful request}) is known. For energy that time can
# be much later than the real data (the API answered with old data), so start 3 days
# earlier; duplicates are harmless.
_AUTOGAP_STREAMS = {
    "frequency": (["frequency"], timedelta(hours=1)),
    "energy": (["public_power", "cbpf", "price"], timedelta(days=3)),
}
# A chunk can take up to 2 attempts x read timeout (+ 5 s pause each). A new chunk is only
# started if that worst case still fits into functionTimeout (240 s) with a safety margin.
_GAPFILL_LAST_START = min(GAPFILL_BUDGET_SECONDS, 225 - 2 * (HTTP_TIMEOUT[1] + 5))
_MINUTE_FMT = "%Y-%m-%dT%H:%MZ"
_GAPFILL_CONTAINER = "gapfill"
_gapfill_storage = None  # cached ContainerClient (or False if storage is not usable)


def _gapfill_container():
    """ContainerClient for GapFill state – connection string or identity-based storage."""
    global _gapfill_storage
    if _gapfill_storage is not None:
        return _gapfill_storage or None
    try:
        from azure.storage.blob import BlobServiceClient
        conn = os.getenv("AzureWebJobsStorage", "")
        if conn and "AccountName=" in conn:
            service = BlobServiceClient.from_connection_string(conn)
        else:
            from azure.identity import DefaultAzureCredential
            uri = os.getenv("AzureWebJobsStorage__blobServiceUri") or \
                f"https://{os.environ['AzureWebJobsStorage__accountName']}.blob.core.windows.net"
            credential = DefaultAzureCredential(
                managed_identity_client_id=os.getenv("AzureWebJobsStorage__clientId"))
            service = BlobServiceClient(account_url=uri, credential=credential)
        container = service.get_container_client(_GAPFILL_CONTAINER)
        try:
            container.create_container()
        except Exception:  # already exists
            pass
        _gapfill_storage = container
    except Exception as error:
        logging.warning("GapFill: storage not usable (%s) – automatic gap detection is off, "
                        "progress is kept in /tmp", error)
        _gapfill_storage = False
    return _gapfill_storage or None


def _read_state(name: str) -> dict | None:
    container = _gapfill_container()
    if container is not None:
        try:
            return json.loads(container.get_blob_client(name).download_blob().readall())
        except Exception:
            pass  # not there yet (or not readable) – try the local file
    try:
        with open(f"/tmp/gapfill_{name}", "rb") as f:
            return json.loads(f.read())
    except (OSError, ValueError):
        return None


def _write_state(name: str, data: dict, create_only: bool = False) -> bool:
    """Saves a state blob. create_only: only if it does not exist yet (returns False then)."""
    payload = json.dumps(data)
    container = _gapfill_container()
    if container is not None:
        try:
            container.get_blob_client(name).upload_blob(payload, overwrite=not create_only)
            return True
        except Exception as error:
            if create_only:
                return False  # exists already (e.g. created by another instance)
            logging.warning("GapFill: could not save %s to storage: %s", name, error)
    if create_only:
        return False
    try:
        with open(f"/tmp/gapfill_{name}", "w", encoding="utf-8") as f:
            f.write(payload)
        return True
    except OSError as error:
        logging.warning("GapFill: could not save %s: %s", name, error)
        return False


def note_data(stream: str, data_until: datetime | None, window_start: datetime) -> None:
    """Called after every FrequencyIngest / EnergyIngest run that sent its data.
    data_until: newest real (not forecast) value in this response, None if empty.
    window_start: start of the range this run asked for.
    If the saved data_until is older than window_start, the values in between are
    missing – an automatic GapFill job is created for that range."""
    if not AUTOGAP_ENABLED or data_until is None or _gapfill_container() is None:
        return
    endpoints, legacy_margin = _AUTOGAP_STREAMS[stream]
    name = f"last_ok_{stream}.json"
    state = _read_state(name) or {}
    previous = None
    try:
        if state.get("data_until"):
            previous = _parse_utc(state["data_until"])
        elif state.get("at"):  # old format: time of the last successful request
            previous = _parse_utc(state["at"]) - legacy_margin
    except ValueError:
        previous = None
    if previous is not None and data_until <= previous:
        return  # nothing new (e.g. the API answered with old data) – keep the state
    _write_state(name, {"data_until": data_until.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")})
    if previous is None or previous >= window_start - timedelta(minutes=5):
        return  # first run, or this run's window covers the time since the last data
    now = datetime.now(timezone.utc)
    start = max(previous - timedelta(minutes=10), now - timedelta(days=AUTOGAP_MAX_DAYS))
    end = window_start + timedelta(minutes=10)
    # The id comes from the previous data_until, so two instances that see the same
    # gap create the job only once.
    key = previous.strftime("%Y-%m-%dT%H:%M:%SZ")
    job_id = "auto-" + hashlib.sha1(f"{stream}|{key}".encode()).hexdigest()[:12]
    job = {"source": f"auto {stream}", "from": start.strftime(_MINUTE_FMT),
           "to": end.strftime(_MINUTE_FMT), "endpoints": endpoints,
           "done": [], "failures": {}, "complete": False, "v": 2}
    for _, open_job in _gapfill_jobs():
        if (open_job.get("source") == job["source"] and open_job.get("from", "") <= job["from"]
                and open_job.get("to", "") >= job["to"]):
            return  # an open job already covers this range
    if _write_state(f"job-{job_id}.json", job, create_only=True):
        logging.warning("GapFill: %s data stopped at %s and starts again at %s – job created, "
                        "GapFill reloads %s..%s", stream, key,
                        data_until.strftime("%Y-%m-%dT%H:%M:%SZ"), job["from"], job["to"])


def note_fallback(endpoint: str, today) -> None:
    """Called when EnergyIngest had to use the request without a time range. That
    request only returns today (local time). Values of the previous day that the API
    had not published yet at midnight (about the last 1-2 h) never come that way, and
    the gap is too short for note_data. Energy-Charts also corrects values of the previous
    day after midnight (seen on 1 Jan 2027: load at 11:00 UTC first 46,851 MW, later
    38,059 MW). So a GapFill job is created once per day for the whole previous day.
    GapFill loads it as soon as a request with a time range works."""
    if not AUTOGAP_ENABLED or _gapfill_container() is None:
        return
    day_start = datetime.combine(today, datetime.min.time(), LOCAL_TZ).astimezone(timezone.utc)
    start = day_start - timedelta(days=1)
    end = day_start + timedelta(minutes=10)
    job_id = "auto-" + hashlib.sha1(f"fallback-day|{endpoint}|{today.isoformat()}".encode()).hexdigest()[:12]
    job = {"source": f"auto {endpoint} fallback", "from": start.strftime(_MINUTE_FMT),
           "to": end.strftime(_MINUTE_FMT), "endpoints": [endpoint],
           "done": [], "failures": {}, "complete": False, "v": 2}
    if _write_state(f"job-{job_id}.json", job, create_only=True):
        logging.warning("GapFill: %s came without a time range – job created for the previous "
                        "day, GapFill reloads %s..%s", endpoint, job["from"], job["to"])


def _gapfill_jobs() -> list[tuple[str, dict]]:
    """All open jobs as (blob name, job), manual first, then automatic by start time."""
    jobs = []
    if GAPFILL_FROM and GAPFILL_TO:
        try:
            _parse_utc(GAPFILL_FROM), _parse_utc(GAPFILL_TO)
            key = hashlib.sha1(
                f"{GAPFILL_FROM}|{GAPFILL_TO}|{sorted(GAPFILL_ENDPOINTS)}".encode()).hexdigest()[:12]
            job = {"source": "manual", "from": GAPFILL_FROM, "to": GAPFILL_TO,
                   "endpoints": sorted(GAPFILL_ENDPOINTS), "done": [], "failures": {}, "complete": False}
            saved = _read_state(f"{key}.json") or {}
            for field in ("done", "failures", "complete"):
                if field in saved:
                    job[field] = saved[field]
            jobs.append((f"{key}.json", job))
        except ValueError:
            logging.error("GapFill: GAPFILL_FROM/GAPFILL_TO are not valid UTC timestamps (%s, %s)",
                          GAPFILL_FROM, GAPFILL_TO)
    container = _gapfill_container()
    if container is not None:
        try:
            names = [b.name for b in container.list_blobs(name_starts_with="job-auto-")]
        except Exception as error:
            logging.warning("GapFill: could not list jobs: %s", error)
            names = []
        auto = [(n, _read_state(n)) for n in names]
        jobs += sorted(((n, j) for n, j in auto if j), key=lambda item: item[1].get("from", ""))
    for name, job in jobs:
        _upgrade_job(name, job)
    open_jobs = [(n, j) for n, j in jobs if not j.get("complete")]
    # The job that waited longest comes first, so a job whose API does not answer
    # does not use up every run and the other jobs still get their turn.
    return sorted(open_jobs, key=lambda item: (item[1].get("last_run", ""), item[1].get("from", "")))


def _upgrade_job(name: str, job: dict) -> None:
    """Jobs from before the outage-aware rule (no "v"): chunks that were given up after
    GAPFILL_MAX_ATTEMPTS failed runs – possibly only because the whole API was down – are
    tried again, and a job that was marked complete because of that is opened again."""
    if job.get("v") == 2:
        return
    failures = job.get("failures", {})
    done = set(job.get("done", []))
    given_up = [k for k, n in failures.items() if n >= GAPFILL_MAX_ATTEMPTS and k in done]
    for key in given_up:
        done.discard(key)
        failures.pop(key, None)
    job["done"], job["failures"], job["v"] = sorted(done), failures, 2
    if given_up:
        job["complete"] = False
        logging.info("GapFill: %s – %d chunks that were given up before are tried again",
                     job.get("source", name), len(given_up))
    _write_state(name, job)


def gapfill_active(endpoints: list[str] | None = None) -> bool:
    """True while a GapFill job is open – with endpoints: a job for one of these endpoints."""
    jobs = _gapfill_jobs()
    if endpoints is None:
        return bool(jobs)
    return any(set(job.get("endpoints", [])) & set(endpoints) for _, job in jobs)


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _gapfill_chunks(start: datetime, end: datetime, endpoints: set[str]) -> list[tuple[str, str, dict]]:
    """All requests for the range: (key, endpoint, params)."""
    chunks = []
    t = start
    while t < end:
        t2 = min(t + timedelta(hours=GAPFILL_ENERGY_HOURS), end)
        chunks.append(("public_power", {"country": COUNTRY, "start": t.strftime(_MINUTE_FMT), "end": t2.strftime(_MINUTE_FMT)}))
        t = t2
    day, last_day = start.astimezone(LOCAL_TZ).date(), end.astimezone(LOCAL_TZ).date()
    while day <= last_day:
        chunks.append(("cbpf", {"country": COUNTRY, "start": day.isoformat(), "end": day.isoformat()}))
        chunks.append(("price", {"bzn": BIDDING_ZONE, "start": day.isoformat(), "end": day.isoformat()}))
        day += timedelta(days=1)
    t = start
    while t < end:
        t2 = min(t + timedelta(hours=GAPFILL_FREQ_HOURS), end)
        chunks.append(("frequency", {"region": FREQ_REGION, "start": t.strftime(_MINUTE_FMT), "end": t2.strftime(_MINUTE_FMT)}))
        t = t2
    return [(f"{ep}|{json.dumps(par, sort_keys=True)}", ep, par) for ep, par in chunks
            if ep in endpoints]


# Minute 2/7/12/..., second 40: offset from the other functions
@app.timer_trigger(schedule="40 2/5 * * * *", arg_name="timer",
                   run_on_startup=False, use_monitor=True)
def GapFill(timer: func.TimerRequest) -> None:
    jobs = _gapfill_jobs()
    if not jobs:
        return

    started = time.monotonic()
    out_of_time = False
    answering: set[str] = set()   # endpoints with at least one working chunk in this run
    fail_streak: dict[str, int] = {}
    with requests.Session() as session:
        session.headers["User-Agent"] = USER_AGENT
        for name, job in jobs:
            try:
                chunks = _gapfill_chunks(_parse_utc(job["from"]), _parse_utc(job["to"]),
                                         set(job.get("endpoints", [])))
            except (KeyError, ValueError):
                logging.error("GapFill: job %s is not valid – skipped", name)
                continue
            done = set(job.get("done", []))
            failures = job.setdefault("failures", {})
            first_fail = job.setdefault("first_fail", {})
            failed_now: list[tuple[str, str, dict]] = []
            attempted = False
            for key, endpoint, params in chunks:
                if key in done:
                    continue
                if endpoint not in answering and fail_streak.get(endpoint, 0) >= 1:
                    continue  # this endpoint does not answer right now – try the others
                if time.monotonic() - started > _GAPFILL_LAST_START:
                    out_of_time = True
                    break
                if not attempted:
                    # mark the job as worked on (for the order of the next runs)
                    attempted = True
                    job["last_run"] = datetime.now(timezone.utc).isoformat()
                    _write_state(name, job)
                envelope = fetch_api(session, endpoint, params)
                if envelope is None:
                    # Skip this chunk for now and go on with the next one, so one slow
                    # chunk does not block the rest. Counted after the loop.
                    fail_streak[endpoint] = fail_streak.get(endpoint, 0) + 1
                    failed_now.append((key, endpoint, params))
                    logging.warning("GapFill: %s %s failed – retry in the next run", endpoint, params)
                else:
                    answering.add(endpoint)
                    fail_streak[endpoint] = 0
                    if endpoint == "frequency":
                        events = _frequency_events(envelope)
                    else:
                        events = envelope_to_events(envelope)
                        if endpoint == "price":
                            for event in events:
                                event["endpoint"] = "price"
                                event["is_forecast"] = False
                    sent = send_to_eventstream(events)
                    done.add(key)
                    logging.info("GapFill %s %s..%s: %d events sent", endpoint,
                                 params.get("start"), params.get("end"), sent)
                job["done"] = sorted(done)
                _write_state(name, job)

            # Count the failures: only if the endpoint worked for other chunks in this run.
            # Otherwise the API is down – keep trying, but not longer than GAPFILL_GIVEUP_HOURS.
            now_utc = datetime.now(timezone.utc)
            for key, endpoint, params in failed_now:
                first_fail.setdefault(key, now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"))
                waited = now_utc - _parse_utc(first_fail[key])
                if endpoint in answering:
                    failures[key] = failures.get(key, 0) + 1
                if failures.get(key, 0) >= GAPFILL_MAX_ATTEMPTS:
                    done.add(key)
                    logging.error("GapFill: %s %s failed %d times while the endpoint answered "
                                  "for other chunks – giving up on this chunk",
                                  endpoint, params, failures[key])
                elif waited > timedelta(hours=GAPFILL_GIVEUP_HOURS):
                    done.add(key)
                    logging.error("GapFill: %s %s still failing after %d h – giving up on this chunk",
                                  endpoint, params, GAPFILL_GIVEUP_HOURS)
            if failed_now:
                job["done"] = sorted(done)
                _write_state(name, job)

            left = len([c for c in chunks if c[0] not in done])
            if left == 0:
                job["complete"] = True
                _write_state(name, job)
                logging.info("GapFill complete: %s %s..%s (%d chunks)",
                             job["source"], job["from"], job["to"], len(chunks))
            else:
                logging.info("GapFill progress: %s %s..%s – %d of %d chunks done, %d left",
                             job["source"], job["from"], job["to"], len(chunks) - left, len(chunks), left)
            if out_of_time:
                break
