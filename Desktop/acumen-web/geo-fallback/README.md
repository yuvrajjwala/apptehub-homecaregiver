# geo-override + geocoding fallback

Server: the Nominatim host. Service: `geo-override.service` (127.0.0.1:8091),
fronted by nginx `location /reverse` for `fleet1.acumengpstrack.in`.

## Lookup flow

```
GET /reverse?lat&lon
  │
  ├─ 1. curated override within 50 m?  ──yes──▶ curated address      (unchanged)
  │
  ├─ 2. Nominatim (India extract)       ──usable──▶ returned byte-for-byte (unchanged)
  │        │
  │        ├─ "Unable to geocode" (miss) ─┐
  │        └─ timeout / 5xx (outage) ─────┤   only when GEO_FALLBACK_ENABLED=1
  │                                       ▼
  ├─ 3. Redis   geo:v1:c:<p>:<latkey>:<lonkey>          hit ──▶ address
  ├─ 4. Postgres geocode_cache (unexpired only)         hit ──▶ address (+ Redis back-fill)
  ├─ 5. Google  ONLY on a miss (not an outage, unless GEO_GOOGLE_ON_OSM_FAILURE=1),
  │             and only if: enabled · key set · breaker closed · unit reserved
  │             (hard limit + daily cap) ─────────────── OK ──▶ address, stored with expiry
  │
  └─ nothing found ──▶ the original Nominatim response / error, exactly as before
```

Measured before building this: 0.26 % of requests miss in Nominatim, and
**100 % of misses are outside India** (UAE, Qatar, Kuwait, Tanzania) because the
import is `india-latest.osm.pbf`. Nominatim p50 is 12.5 ms locally, so its
results are deliberately **not** cached — it would save ~10 ms at the cost of
memory and staleness.

## Files

| Path | Purpose |
|---|---|
| `/opt/geo-override/geo-override.py` | existing service; small hook added |
| `/opt/geo-override/geofallback.py` | Redis → Postgres → Google chain, counter, breaker, metrics |
| `/opt/geo-override/geoctl.py` | local admin CLI |
| `/opt/geo-override-next/` | staged release: code, `migrations/`, `tests/`, `deploy.sh`, `rollback.sh` |
| `/etc/acumen-geo/geo.env` | **secrets + flags**, root-only (600) |
| `/etc/redis/acumen-geo.conf` | Redis hardening (localhost, password, 256 MB, volatile-lru) |
| `/etc/systemd/system/geo-override.service.d/fallback.conf` | added by deploy: `EnvironmentFile=` |

## Configuration (`/etc/acumen-geo/geo.env`)

| Variable | Default | Meaning |
|---|---|---|
| `GEO_FALLBACK_ENABLED` | `0` | master switch. `0` = byte-identical to before |
| `GEO_GOOGLE_ENABLED` | `0` | allow Google calls |
| `GEO_GOOGLE_ON_OSM_FAILURE` | `0` | also call Google when Nominatim is *down* (not recommended) |
| `GEO_GOOGLE_API_KEY` | — | secret |
| `GEO_GOOGLE_HARD_LIMIT` | `1000000` | lifetime cap on attempted Google requests |
| `GEO_GOOGLE_DAILY_LIMIT` | `5000` | per-UTC-day cap, `0` = off |
| `GEO_CACHE_PRECISION` | `4` | decimal places in the cell key (4 ≈ 11 m) |
| `GEO_GOOGLE_RETENTION_DAYS` | `30` | max age of Google content in Redis **and** Postgres. `0` = never store |
| `GEO_REDIS_TTL_S` | `604800` | Redis TTL for positives (always ≤ retention) |
| `GEO_NEGATIVE_TTL_S` | `86400` | how long a ZERO_RESULTS cell is not re-asked |
| `GEO_GOOGLE_TIMEOUT_S` / `_MAX_ATTEMPTS` | `2.0` / `2` | per attempt; worst case ≈ 4.5 s |
| `GEO_GOOGLE_LANGUAGE` | `en` | |
| `GEO_ALERT_WEBHOOK_URL` | empty | optional POST `{"text": ...}` on the limit alert |
| `GEO_REDIS_URL`, `GEO_DB_DSN`, `GEO_STATUS_TOKEN` | generated | secrets |

## The Google counter

- Postgres row `geocode_quota(provider='google')` is the single source of truth:
  persistent across restarts and Redis loss, shared by every process/server.
- **Unit = one attempted outbound request.** Reserved *before* the HTTP request
  by one conditional `UPDATE ... WHERE used < limit RETURNING`. Postgres
  re-checks that predicate on the locked row, so concurrency cannot overshoot
  (tested: 8 processes × 4 threads × 40 attempts against a limit of 100 → exactly 100).
- Every retry reserves its own unit; units are never refunded. The counter can
  over-count billable calls slightly (an attempt that never reached Google),
  never under-count.
- Postgres unreachable → no unit can be reserved → **Google is not called**.
- On reaching the limit: `disabled_at` is set durably, and the single process
  that flips it logs (CRITICAL, journald) + records in `geocode_events` (+ webhook):
  `Google Maps Geocoding API usage has reached 1,000,000 requests. Google fallback has been disabled.`
  It stays disabled across restarts until an operator runs `geoctl enable`.
- This is an application safety limit, not a statement about Google's free tier or billing.

## Circuit breaker (independent of the limit)

Retryable: timeouts, network errors, HTTP 429/5xx, `OVER_QUERY_LIMIT`, `UNKNOWN_ERROR`
→ at most `GEO_GOOGLE_MAX_ATTEMPTS`, full-jitter backoff, inside a fixed time budget.
5 consecutive failures → open 60 s, doubling to 10 min; one half-open probe at a time.
`REQUEST_DENIED` / `OVER_DAILY_LIMIT` / HTTP 401/403 → **config error**: no retry,
breaker open 15 min, event recorded. `INVALID_REQUEST` → no retry. `ZERO_RESULTS`
→ healthy; cell stored as negative, never as an address.

## Redis

Keys: `geo:v1:c:<precision>:<lat_key>:<lon_key>` (value `{"s":"ok","resp":…}` or
`{"s":"neg"}`), `geo:v1:lock:…` (SET NX PX, released by compare-and-delete),
`geo:v1:metrics` (cumulative counters, no TTL). Every address key has a TTL, so
`volatile-lru` can evict them but never the metrics hash. Each Redis call has a
150 ms timeout; after a failure Redis is skipped for 10 s.

Duplicate Google calls are prevented by: in-process single-flight → Redis
cross-process lock (losers wait for the winner's result) → double-check after
the lock → unique-constraint upsert in Postgres.

## Monitoring

```
geoctl status        # full JSON from the running service
geoctl quota         # counter row
geoctl events        # limit / config / manual events
journalctl -u geo-override -o cat | grep geo-fallback   # JSON logs, 5-min summaries
```
Status includes: Google requests total / remaining / usage %, daily usage,
status (`enabled` · `disabled` · `paused_transient` · `paused_config_error` ·
`disabled_limit_reached`), breaker, Google p50/p95 latency and error rate,
OSM/Redis/DB hits, fallbacks, failures, cache-hit ratio — since start and
cumulative. The endpoint `/__geo/status` is loopback-only and token-protected;
nginx never forwards it.

## Admin

```
geoctl disable [reason]     # stop Google now (persists)
geoctl enable               # refuses while used >= limit
geoctl reset-counter --yes  # back to 0, re-arm alert
geoctl scrub                # scrub expired Google content now
```
To test the limit without real calls: run the test suite (`tests/`), or set a
low `GEO_GOOGLE_HARD_LIMIT` on a canary.

## Tests

```
cd /opt/geo-override-next
set -a; . /etc/acumen-geo/geo.env; set +a
export GEO_TEST_DB_DSN="$(echo "$GEO_DB_DSN" | sed 's/dbname=geocoding /dbname=geocoding_test /')"
export GEO_TEST_REDIS_URL="${GEO_REDIS_URL%/0}/15"
unset GEO_DB_DSN GEO_REDIS_URL GEO_GOOGLE_API_KEY
python3 -m unittest -v tests/test_geofallback.py
```
Uses only `geocoding_test` and Redis db 15 (the suite refuses anything else) and
local fake Google/Nominatim servers. No real quota is used.

## Deploy / staged rollout / rollback

```
/opt/geo-override-next/deploy.sh      # backs up, installs, restarts once, health-checks, auto-rolls back
```
1. **Stage 1** — deploy with all flags `0`. Behaviour identical (verified by replaying 2,030 real requests).
2. **Stage 2** — `GEO_FALLBACK_ENABLED=1`, restart. Redis/Postgres consulted on misses; no Google.
3. **Stage 3** — `GEO_GOOGLE_ENABLED=1`, `GEO_GOOGLE_DAILY_LIMIT=500`, restart. Watch `geoctl status` for a day.
4. **Stage 4** — raise `GEO_GOOGLE_DAILY_LIMIT` (expected need ≈ 1,000–1,200/day).

Each restart reloads 12 MB of curated points; `/reverse` is unavailable for
those seconds (pre-existing behaviour of any restart of this service).

Rollback, fastest first:
- `GEO_GOOGLE_ENABLED=0` + restart → no Google calls.
- `GEO_FALLBACK_ENABLED=0` + restart → behaviour identical to before.
- `/opt/geo-override/rollback.sh` → restores the original files and unit config.

None of these touch the database, Redis, or the counter. Full removal:
`DROP DATABASE geocoding; DROP DATABASE geocoding_test; DROP ROLE geocoder;`,
`apt remove redis-server python3-redis`, delete `/etc/acumen-geo`.

## Google Maps Platform terms

From Google's Geocoding policies page (last updated 2026-10-23):
"Content pre-fetching, caching, or storage is generally restricted, with the
exception of place IDs, which can be stored indefinitely." and "Geocoding API
results displayed on a map must be shown on a Google Map, and attribution is
required when displaying data without a Google Map."

Therefore, by default: Google content expires after 30 days and is then
scrubbed (status `expired`, address and coordinates nulled, `place_id` kept);
it is never merged into the curated/OSM data; responses carry
`"source": "google"` / `"google-cache"` and `"licence": "Data (c) Google Maps"`.
Whether reusing a cached Google address for a later request is permitted under
your agreement, and whether showing these addresses on the non-Google (Leaflet)
maps is permitted, are for you to confirm with Google — set
`GEO_GOOGLE_RETENTION_DAYS` accordingly (`0` disables storage entirely).
