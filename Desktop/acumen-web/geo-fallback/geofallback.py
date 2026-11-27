#!/usr/bin/env python3
"""
geofallback - second-chance reverse geocoding for points the self-hosted
Nominatim cannot resolve (today: everything outside its India extract).

geo-override.py calls resolve() ONLY after Nominatim gave no usable answer.
Points Nominatim answers never reach this module.

Lookup order for such a point:
  1. Redis     geo:v1:c:<precision>:<lat_key>:<lon_key>
  2. Postgres  geocode_cache, unexpired rows only
  3. Google Geocoding API - only when enabled, under the hard limit, under
     the daily cap, and the circuit breaker allows it.

Every failure (Redis down, Postgres down, Google down, a bug in here) degrades
to "no fallback result" (None). The caller then returns exactly what it
returned before this module existed. resolve() never raises.

Google usage counter - definition used everywhere in this module:
  one unit = one ATTEMPTED outbound Google request. The unit is reserved
  atomically in Postgres *before* the HTTP request is opened, and each retry
  attempt reserves its own unit. Units are never refunded. The counter can
  therefore over-count billable requests (an attempt that dies before reaching
  Google still costs a unit) but can never under-count them, and no request is
  ever sent without a reserved unit. If Postgres is unreachable no unit can be
  reserved, so Google is not called (fail closed).
"""
import difflib
import hmac
import json
import math
import os
import random
import re
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from contextlib import contextmanager
from decimal import ROUND_HALF_UP, Decimal

try:
    import redis as _redis
except Exception:  # pragma: no cover - dependency missing => Redis layer off
    _redis = None

try:
    import psycopg2
    import psycopg2.extras
    import psycopg2.pool
except Exception:  # pragma: no cover - dependency missing => DB layer off
    psycopg2 = None

VERSION = "1.1.0"
KEY_PREFIX = "geo:v1"
GOOGLE_URL = "https://maps.googleapis.com/maps/api/geocode/json"
LOCALITY_PROVIDER = "google_locality"

# A Nominatim answer with none of these is "coarse": only tehsil / district /
# state / postcode. Measured on a full day of real traffic: 6.5 % of Indian
# lookups, almost all rural, where the OSM extract has no village or road.
OSM_LOCALITY_KEYS = ("village", "town", "city", "suburb", "hamlet", "neighbourhood", "quarter",
                     "city_district", "locality", "isolated_dwelling", "residential", "municipality")

# Rough India bounding box - only used to keep the Google-for-misses path
# (Nominatim had nothing at all) away from vehicles abroad when
# GEO_GOOGLE_SCOPE=india.
INDIA_BBOX = (6.0, 37.5, 68.0, 97.5)

LOCATION_QUALITY = {"ROOFTOP": 4, "RANGE_INTERPOLATED": 3, "GEOMETRIC_CENTER": 2, "APPROXIMATE": 1}
PRECISE_LOCATION_TYPES = ("ROOFTOP", "RANGE_INTERPOLATED")


def alert_message(limit):
    # With the default limit this is exactly:
    # "Google Maps Geocoding API usage has reached 1,000,000 requests. Google fallback has been disabled."
    return "Google Maps Geocoding API usage has reached {:,} requests. Google fallback has been disabled.".format(limit)


# --------------------------------------------------------------------------
# logging: one JSON object per line on stderr (journald). Never logs keys,
# passwords, URLs containing the key, or full-precision coordinates.
# --------------------------------------------------------------------------
_log_lock = threading.Lock()


def log(level, event, **fields):
    rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "level": level,
           "svc": "geo-fallback", "event": event}
    rec.update(fields)
    line = json.dumps(rec, separators=(",", ":"), default=str)
    with _log_lock:
        try:
            sys.stderr.write(line + "\n")
            sys.stderr.flush()
        except Exception:
            pass


def coarse(lat, lon):
    """~1 km, enough to debug a region without logging a vehicle's position."""
    return "%.2f,%.2f" % (lat, lon)


# --------------------------------------------------------------------------
# configuration
# --------------------------------------------------------------------------
def _bool(env, name, default):
    v = env.get(name)
    return default if v is None or v.strip() == "" else v.strip().lower() in ("1", "true", "yes", "on")


def _int(env, name, default, lo=None, hi=None):
    try:
        v = int(str(env.get(name, default)).strip())
    except Exception:
        v = default
    if lo is not None:
        v = max(lo, v)
    if hi is not None:
        v = min(hi, v)
    return v


def _float(env, name, default, lo=None, hi=None):
    try:
        v = float(str(env.get(name, default)).strip())
    except Exception:
        v = default
    if not math.isfinite(v):
        v = default
    if lo is not None:
        v = max(lo, v)
    if hi is not None:
        v = min(hi, v)
    return v


class Config:
    def __init__(self, env=None):
        env = os.environ if env is None else env
        # master switches - both default OFF, so deploying the code alone
        # changes nothing
        self.fallback_enabled = _bool(env, "GEO_FALLBACK_ENABLED", False)
        self.google_enabled = _bool(env, "GEO_GOOGLE_ENABLED", False)
        # Nominatim timing out / 5xx is an outage, not a coverage gap. Sending
        # all traffic to Google during one would burn the limit in hours, so
        # by default an outage is answered from Redis/Postgres only.
        self.google_on_osm_failure = _bool(env, "GEO_GOOGLE_ON_OSM_FAILURE", False)

        self.google_api_key = (env.get("GEO_GOOGLE_API_KEY") or "").strip()
        self.google_url = (env.get("GEO_GOOGLE_URL") or GOOGLE_URL).strip()
        self.google_language = (env.get("GEO_GOOGLE_LANGUAGE") or "en").strip()
        self.google_timeout = _float(env, "GEO_GOOGLE_TIMEOUT_S", 2.0, 0.2, 10.0)
        self.google_max_attempts = _int(env, "GEO_GOOGLE_MAX_ATTEMPTS", 2, 1, 3)
        self.google_backoff_base = _float(env, "GEO_GOOGLE_BACKOFF_BASE_S", 0.25, 0.0, 2.0)
        self.google_max_concurrency = _int(env, "GEO_GOOGLE_MAX_CONCURRENCY", 4, 1, 32)
        self.max_precise_distance_m = _float(env, "GEO_GOOGLE_MAX_PRECISE_DISTANCE_M", 1000.0, 50.0, 100000.0)

        self.hard_limit = _int(env, "GEO_GOOGLE_HARD_LIMIT", 1_000_000, 0)
        self.daily_limit = _int(env, "GEO_GOOGLE_DAILY_LIMIT", 5000, 0)  # 0 = no daily cap

        self.precision = _int(env, "GEO_CACHE_PRECISION", 4, 3, 6)

        # India enrichment: when Nominatim's Indian answer is coarse, add the
        # village/locality name Google knows for that ~1 km cell in front of
        # OSM's own tehsil/district/state.
        self.osm_coarse_fallback = _bool(env, "GEO_OSM_COARSE_FALLBACK", False)
        self.locality_precision = _int(env, "GEO_LOCALITY_PRECISION", 2, 1, 4)
        # "india": Google is only used for India (coarse enrichment, and
        # misses inside the India box). "all": also for vehicles abroad.
        self.google_scope = (env.get("GEO_GOOGLE_SCOPE") or "all").strip().lower()
        # Upper bound on how long Google-derived content is kept anywhere
        # (Redis TTL and Postgres expires_at). 0 = never store it.
        self.retention_days = _int(env, "GEO_GOOGLE_RETENTION_DAYS", 30, 0, 365)
        self.redis_ttl = _int(env, "GEO_REDIS_TTL_S", 7 * 86400, 60)
        self.negative_ttl = _int(env, "GEO_NEGATIVE_TTL_S", 86400, 60)
        self.lock_ttl_ms = _int(env, "GEO_LOCK_TTL_MS", 8000, 1000)
        self.coalesce_wait = _float(env, "GEO_COALESCE_WAIT_S", 3.0, 0.1, 15.0)

        self.breaker_threshold = _int(env, "GEO_BREAKER_THRESHOLD", 5, 1)
        self.breaker_cooldown = _float(env, "GEO_BREAKER_COOLDOWN_S", 60.0, 1.0)
        self.breaker_max_cooldown = _float(env, "GEO_BREAKER_MAX_COOLDOWN_S", 600.0, 1.0)
        self.config_error_cooldown = _float(env, "GEO_CONFIG_ERROR_COOLDOWN_S", 900.0, 1.0)

        self.redis_url = (env.get("GEO_REDIS_URL") or "").strip()
        self.redis_timeout = _float(env, "GEO_REDIS_TIMEOUT_S", 0.15, 0.01, 2.0)
        self.db_dsn = (env.get("GEO_DB_DSN") or "").strip()
        self.status_token = (env.get("GEO_STATUS_TOKEN") or "").strip()
        self.alert_webhook_url = (env.get("GEO_ALERT_WEBHOOK_URL") or "").strip()
        self.background = _bool(env, "GEO_BACKGROUND_TASKS", True)

    def public(self):
        """Config safe to show on the status page - no secrets."""
        return {
            "fallback_enabled": self.fallback_enabled,
            "google_enabled": self.google_enabled,
            "google_on_osm_failure": self.google_on_osm_failure,
            "google_key_configured": bool(self.google_api_key),
            "google_language": self.google_language,
            "google_timeout_s": self.google_timeout,
            "google_max_attempts": self.google_max_attempts,
            "google_max_concurrency": self.google_max_concurrency,
            "hard_limit": self.hard_limit,
            "daily_limit": self.daily_limit,
            "cache_precision": self.precision,
            "osm_coarse_fallback": self.osm_coarse_fallback,
            "locality_precision": self.locality_precision,
            "google_scope": self.google_scope,
            "retention_days": self.retention_days,
            "redis_ttl_s": self.redis_ttl,
            "negative_ttl_s": self.negative_ttl,
            "redis_configured": bool(self.redis_url),
            "db_configured": bool(self.db_dsn),
            "alert_webhook_configured": bool(self.alert_webhook_url),
        }


# --------------------------------------------------------------------------
# metrics
# --------------------------------------------------------------------------
class Metrics:
    def __init__(self):
        self._lock = threading.Lock()
        self._c = {}
        self._unflushed = {}
        self._lat = deque(maxlen=1000)

    def inc(self, name, n=1):
        with self._lock:
            self._c[name] = self._c.get(name, 0) + n
            self._unflushed[name] = self._unflushed.get(name, 0) + n

    def latency(self, ms):
        with self._lock:
            self._lat.append(ms)

    def peek_unflushed(self):
        with self._lock:
            return dict(self._unflushed)

    def take_unflushed(self):
        with self._lock:
            d, self._unflushed = self._unflushed, {}
            return d

    def restore_unflushed(self, d):
        with self._lock:
            for k, v in d.items():
                self._unflushed[k] = self._unflushed.get(k, 0) + v

    def snapshot(self):
        with self._lock:
            c = dict(self._c)
            lat = sorted(self._lat)

        def pct(p):
            return round(lat[min(len(lat) - 1, int(p * len(lat)))], 1) if lat else None

        return c, {"n": len(lat), "p50": pct(0.50), "p95": pct(0.95), "max": round(lat[-1], 1) if lat else None}


def derived(c):
    """Ratios computed from a counter dict (process-local or cumulative)."""
    g = lambda k: c.get(k, 0)
    served_cache = g("redis_hits") + g("db_hits")
    lookups = g("fallback_lookups")
    req = g("google_requests")
    errs = sum(v for k, v in c.items() if k.startswith("google_error_"))
    osm_total = g("osm_hits") + g("osm_coarse") + g("osm_misses") + g("osm_errors")
    loc_cached = g("locality_redis_hits") + g("locality_db_hits")
    return {
        # share of fallback lookups answered by Redis or Postgres
        "cache_hit_ratio": round(served_cache / lookups, 4) if lookups else None,
        # share of all Nominatim-routed requests Nominatim answered in full
        "osm_hit_ratio": round(g("osm_hits") / osm_total, 6) if osm_total else None,
        # India: share of coarse OSM answers that got a village/locality added
        "india_coarse_enriched_ratio": round(g("locality_added") / g("osm_coarse"), 4) if g("osm_coarse") else None,
        # India: share of locality lookups served from Redis/Postgres, not Google
        "india_locality_cache_ratio": round(loc_cached / g("locality_lookups"), 4) if g("locality_lookups") else None,
        "google_error_rate": round(errs / req, 4) if req else None,
    }


# --------------------------------------------------------------------------
# circuit breaker (process-local; independent of the hard limit)
# --------------------------------------------------------------------------
class CircuitBreaker:
    # A half-open probe that never reports back (skipped by the quota, the
    # cross-process lock, the concurrency cap...) must not wedge the breaker
    # half-open forever; after this long another probe is allowed.
    PROBE_TIMEOUT_S = 30.0

    def __init__(self, cfg, clock=time.monotonic):
        self.cfg = cfg
        self._clock = clock
        self._lock = threading.Lock()
        self.state = "closed"          # closed | open | half_open
        self.reason = None             # transient | config_error
        self.failures = 0
        self.trips = 0
        self.open_until = 0.0
        self._probe_out = False
        self._probe_at = 0.0

    def allow(self):
        with self._lock:
            if self.state == "closed":
                return True
            now = self._clock()
            if self.state == "open" and now >= self.open_until:
                self.state = "half_open"
                self._probe_out = False
            if self.state == "half_open" and (not self._probe_out or now - self._probe_at > self.PROBE_TIMEOUT_S):
                self._probe_out = True      # one probe at a time
                self._probe_at = now
                return True
            return False

    def success(self):
        with self._lock:
            if self.state != "closed":
                log("INFO", "google_breaker_closed", after_trips=self.trips)
            self.state, self.reason, self.failures, self.trips, self._probe_out = "closed", None, 0, 0, False

    def failure(self):
        with self._lock:
            self.failures += 1
            if self.state == "half_open" or self.failures >= self.cfg.breaker_threshold:
                self.trips += 1
                cooldown = min(self.cfg.breaker_max_cooldown, self.cfg.breaker_cooldown * (2 ** (self.trips - 1)))
                self._open(cooldown, "transient")

    def config_error(self):
        with self._lock:
            self.trips += 1
            self._open(self.cfg.config_error_cooldown, "config_error")

    def _open(self, cooldown, reason):
        self.state, self.reason, self._probe_out = "open", reason, False
        self.open_until = self._clock() + cooldown
        log("WARN", "google_breaker_open", reason=reason, cooldown_s=round(cooldown, 1), failures=self.failures)

    def snapshot(self):
        with self._lock:
            return {"state": self.state, "reason": self.reason, "consecutive_failures": self.failures,
                    "trips": self.trips,
                    "retry_in_s": round(max(0.0, self.open_until - self._clock()), 1) if self.state == "open" else 0}


# --------------------------------------------------------------------------
# Redis layer - every call bounded by a short socket timeout; after a failure
# Redis is skipped for a few seconds so an outage adds no per-request latency.
# --------------------------------------------------------------------------
_UNLOCK_LUA = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"


class RedisStore:
    BACKOFF_S = 10.0

    def __init__(self, cfg, metrics):
        self.metrics = metrics
        self._down_until = 0.0
        self._r = None
        if cfg.redis_url and _redis is not None:
            try:
                self._r = _redis.Redis.from_url(cfg.redis_url, socket_timeout=cfg.redis_timeout,
                                                socket_connect_timeout=cfg.redis_timeout,
                                                health_check_interval=30, decode_responses=True)
            except Exception as e:
                log("ERROR", "redis_config_invalid", error=type(e).__name__)
                self._r = None

    @property
    def available(self):
        return self._r is not None and time.monotonic() >= self._down_until

    def _fail(self, op, e):
        first = time.monotonic() >= self._down_until
        self._down_until = time.monotonic() + self.BACKOFF_S
        self.metrics.inc("redis_errors")
        if first:
            log("WARN", "redis_unavailable", op=op, error=type(e).__name__, skip_s=self.BACKOFF_S)

    def get_json(self, key):
        if not self.available:
            return None
        try:
            raw = self._r.get(key)
            return json.loads(raw) if raw else None
        except Exception as e:
            self._fail("get", e)
            return None

    def set_json(self, key, value, ttl):
        if not self.available or ttl <= 0:
            return False
        try:
            self._r.set(key, json.dumps(value, separators=(",", ":")), ex=int(ttl))
            return True
        except Exception as e:
            self._fail("set", e)
            return False

    def acquire_lock(self, key, ttl_ms):
        """token str = acquired, False = held elsewhere, None = Redis unavailable."""
        if not self.available:
            return None
        token = uuid.uuid4().hex
        try:
            return token if self._r.set(key, token, nx=True, px=int(ttl_ms)) else False
        except Exception as e:
            self._fail("lock", e)
            return None

    def release_lock(self, key, token):
        if not token or self._r is None:
            return
        try:
            self._r.eval(_UNLOCK_LUA, 1, key, token)
        except Exception as e:
            self._fail("unlock", e)

    def hincr_many(self, name, deltas):
        if not deltas or not self.available:
            return False
        try:
            pipe = self._r.pipeline(transaction=False)
            for k, v in deltas.items():
                pipe.hincrby(name, k, v)
            pipe.execute()
            return True
        except Exception as e:
            self._fail("hincr", e)
            return False

    def hgetall(self, name):
        if not self.available:
            return None
        try:
            return {k: int(v) for k, v in self._r.hgetall(name).items()}
        except Exception as e:
            self._fail("hgetall", e)
            return None


# --------------------------------------------------------------------------
# Postgres layer
# --------------------------------------------------------------------------
class DbUnavailable(Exception):
    pass


class DbStore:
    BACKOFF_S = 10.0
    MAX_CONN = 8

    def __init__(self, cfg, metrics):
        self.cfg = cfg
        self.metrics = metrics
        self._pool = None
        self._pool_lock = threading.Lock()
        self._down_until = 0.0
        # Never ask the pool for more connections than it holds: an exhausted
        # pool raises, and that must read as "busy", not as "database down".
        self._slots = threading.BoundedSemaphore(self.MAX_CONN)

    @property
    def available(self):
        return bool(self.cfg.db_dsn) and psycopg2 is not None and time.monotonic() >= self._down_until

    def _get_pool(self):
        if self._pool is None:
            with self._pool_lock:
                if self._pool is None:
                    self._pool = psycopg2.pool.ThreadedConnectionPool(
                        1, self.MAX_CONN, self.cfg.db_dsn,
                        options="-c statement_timeout=2000 -c lock_timeout=1000 -c idle_in_transaction_session_timeout=10000")
        return self._pool

    def _fail(self, op, e):
        first = time.monotonic() >= self._down_until
        self._down_until = time.monotonic() + self.BACKOFF_S
        self.metrics.inc("db_errors")
        if first:
            log("WARN", "db_unavailable", op=op, error=type(e).__name__, skip_s=self.BACKOFF_S)

    @contextmanager
    def _cursor(self, op):
        if not self.available:
            raise DbUnavailable(op)
        if not self._slots.acquire(timeout=1.0):
            self.metrics.inc("db_busy")
            raise DbUnavailable(op)
        conn = None
        broken = False
        try:
            conn = self._get_pool().getconn()
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                yield cur
            conn.commit()
        except DbUnavailable:
            raise
        except Exception as e:
            broken = True
            try:
                if conn is not None:
                    conn.rollback()
            except Exception:
                pass
            self._fail(op, e)
            raise DbUnavailable(op) from e
        finally:
            if conn is not None:
                try:
                    self._pool.putconn(conn, close=broken)
                except Exception:
                    pass
            self._slots.release()

    # -- quota -------------------------------------------------------------
    def ensure_quota_row(self):
        with self._cursor("ensure_quota") as cur:
            cur.execute("""INSERT INTO geocode_quota (provider, hard_limit) VALUES ('google', %s)
                           ON CONFLICT (provider) DO UPDATE SET hard_limit = EXCLUDED.hard_limit""",
                        (self.cfg.hard_limit,))

    def reserve_google(self):
        """Atomically reserve one Google request unit.

        Returns (True, {"used", "day_used"}) or (False, reason). One UPDATE
        under the row lock: Postgres re-checks the WHERE clause against the
        locked, latest row version, so concurrent callers in any number of
        threads/processes/servers can never push `used` past the limit.
        """
        with self._cursor("reserve") as cur:
            cur.execute("""
                UPDATE geocode_quota
                   SET used = used + 1,
                       day_used = CASE WHEN day = current_date THEN day_used + 1 ELSE 1 END,
                       day = current_date,
                       updated_at = now()
                 WHERE provider = 'google'
                   AND disabled_at IS NULL
                   AND used < %(hard)s
                   AND (%(daily)s <= 0 OR day <> current_date OR day_used < %(daily)s)
             RETURNING used, day_used""", {"hard": self.cfg.hard_limit, "daily": self.cfg.daily_limit})
            row = cur.fetchone()
            if row:
                return True, {"used": row["used"], "day_used": row["day_used"]}
            cur.execute("SELECT used, day, day_used, disabled_at, disabled_reason FROM geocode_quota WHERE provider='google'")
            q = cur.fetchone()
        if q is None:
            return False, "no_quota_row"
        if q["used"] >= self.cfg.hard_limit:
            return False, "hard_limit"
        if q["disabled_at"] is not None:
            return False, "disabled_" + (q["disabled_reason"] or "manual")
        return False, "daily_limit"

    def mark_limit_reached(self):
        """Disable Google durably. True only for the single caller that
        flipped it, so the alert is raised once per threshold event."""
        with self._cursor("mark_limit") as cur:
            cur.execute("""
                UPDATE geocode_quota
                   SET disabled_at = COALESCE(disabled_at, now()),
                       disabled_reason = COALESCE(disabled_reason, 'hard_limit'),
                       alert_sent_at = now(), updated_at = now()
                 WHERE provider = 'google' AND used >= %s AND alert_sent_at IS NULL
             RETURNING used""", (self.cfg.hard_limit,))
            row = cur.fetchone()
            return row["used"] if row else None

    def quota(self):
        with self._cursor("quota") as cur:
            cur.execute("""SELECT used, hard_limit, day, day_used, disabled_at, disabled_reason,
                                  alert_sent_at, updated_at FROM geocode_quota WHERE provider='google'""")
            return cur.fetchone()

    def event(self, level, kind, message, details=None):
        try:
            with self._cursor("event") as cur:
                cur.execute("INSERT INTO geocode_events (level, kind, message, details) VALUES (%s,%s,%s,%s)",
                            (level, kind, message, json.dumps(details or {}, default=str)))
        except DbUnavailable:
            pass

    # -- cache -------------------------------------------------------------
    def get_cell(self, p, la, lo, provider="google"):
        with self._cursor("get_cell") as cur:
            cur.execute("""
                UPDATE geocode_cache SET hit_count = hit_count + 1, last_hit_at = now()
                 WHERE precision=%s AND lat_key=%s AND lon_key=%s AND provider=%s
                   AND expires_at > now() AND status IN ('ok','zero_results')
             RETURNING status, formatted_address, components, place_id, result_lat, result_lon,
                       quality, EXTRACT(EPOCH FROM (expires_at - now()))::int AS ttl_s""", (p, la, lo, provider))
            return cur.fetchone()

    def upsert(self, p, la, lo, rec, ttl_s, provider="google"):
        """Insert or refresh one cell. Never lets an inferior result (a
        zero_results, or a lower-quality address) replace a better unexpired
        one. Returns True if a row was written."""
        with self._cursor("upsert") as cur:
            cur.execute("""
                INSERT INTO geocode_cache (precision, lat_key, lon_key, provider, status, formatted_address,
                                           components, place_id, location_type, result_types, result_lat,
                                           result_lon, quality, fetched_at, expires_at)
                VALUES (%(p)s, %(la)s, %(lo)s, %(prov)s, %(status)s, %(fa)s, %(comp)s, %(pid)s, %(lt)s,
                        %(types)s, %(rlat)s, %(rlon)s, %(q)s, now(), now() + make_interval(secs => %(ttl)s))
                ON CONFLICT (precision, lat_key, lon_key, provider) DO UPDATE SET
                    status = EXCLUDED.status, formatted_address = EXCLUDED.formatted_address,
                    components = EXCLUDED.components,
                    place_id = COALESCE(EXCLUDED.place_id, geocode_cache.place_id),
                    location_type = EXCLUDED.location_type, result_types = EXCLUDED.result_types,
                    result_lat = EXCLUDED.result_lat, result_lon = EXCLUDED.result_lon,
                    quality = EXCLUDED.quality, fetched_at = EXCLUDED.fetched_at,
                    expires_at = EXCLUDED.expires_at, scrubbed_at = NULL
                WHERE geocode_cache.status <> 'ok'
                   OR geocode_cache.expires_at <= now()
                   OR EXCLUDED.quality >= geocode_cache.quality
             RETURNING id""", {
                "p": p, "la": la, "lo": lo, "prov": provider, "status": rec["status"],
                "fa": rec.get("formatted_address"),
                "comp": json.dumps(rec["components"]) if rec.get("components") is not None else None,
                "pid": rec.get("place_id"), "lt": rec.get("location_type"), "types": rec.get("result_types"),
                "rlat": rec.get("result_lat"), "rlon": rec.get("result_lon"), "q": rec.get("quality", 0),
                "ttl": int(ttl_s)})
            return cur.fetchone() is not None

    def scrub_expired(self):
        """Remove Google-derived content past its retention window. Keeps the
        row (our own cell key) and place_id, which Google lets us keep."""
        with self._cursor("scrub") as cur:
            cur.execute("""
                UPDATE geocode_cache
                   SET status = 'expired', formatted_address = NULL, components = NULL,
                       location_type = NULL, result_types = NULL, result_lat = NULL, result_lon = NULL,
                       scrubbed_at = now()
                 WHERE provider LIKE 'google%%' AND expires_at <= now() AND status <> 'expired'""")
            return cur.rowcount

    def cache_stats(self):
        with self._cursor("cache_stats") as cur:
            cur.execute("""SELECT provider, status, count(*) AS n FROM geocode_cache GROUP BY provider, status""")
            out = {}
            for r in cur.fetchall():
                out.setdefault(r["provider"], {})[r["status"]] = r["n"]
            return out


# --------------------------------------------------------------------------
# helpers shared with geo-override.py
# --------------------------------------------------------------------------
def classify_osm(code, body):
    """'ok' (usable address), 'coarse' (an address, but no road and no
    village/town/locality - only tehsil/district/state), 'miss' (Nominatim
    answered, but no address), 'error' (Nominatim itself failed)."""
    if code != 200:
        return "error"
    try:
        d = json.loads(body)
    except Exception:
        return "error"
    if not isinstance(d, dict) or "error" in d:
        return "miss"
    dn = d.get("display_name")
    a = d.get("address")
    if isinstance(dn, str) and dn.strip() and isinstance(a, dict):
        if "road" not in a and not any(k in a for k in OSM_LOCALITY_KEYS):
            return "coarse"
        return "ok"
    return "miss"


def in_india_box(lat, lon):
    return INDIA_BBOX[0] <= lat <= INDIA_BBOX[1] and INDIA_BBOX[2] <= lon <= INDIA_BBOX[3]


def _letters(s):
    return re.sub(r"[^a-z0-9]", "", s.casefold())


def already_named(part, display_name, threshold=0.85):
    """True if OSM's display_name already names `part`, allowing for the
    spelling differences between Google and OSM ("Sultan Bathery" vs
    "Sulthanbathery", "Bhala Khurd" vs "Bhalakhurd")."""
    p = _letters(part)
    if not p:
        return True
    for osm in display_name.split(","):
        o = _letters(osm)
        if not o:
            continue
        if p in o or difflib.SequenceMatcher(None, p, o).ratio() >= threshold:
            return True
    return False


def valid_coords(lat, lon):
    return (isinstance(lat, (int, float)) and isinstance(lon, (int, float))
            and math.isfinite(lat) and math.isfinite(lon)
            and -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0
            and not (lat == 0.0 and lon == 0.0))


def haversine_m(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (math.sin(math.radians(lat2 - lat1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2)
    return 2 * 6371000.0 * math.asin(math.sqrt(min(1.0, a)))


def components_to_address(components):
    """Google address_components -> Nominatim-style address object. Values are
    always strings (the tracking platform reads them with a strict string
    getter). Nothing is invented: a key only appears if Google returned it."""
    by_type = {}
    for c in components or []:
        if not isinstance(c, dict):
            continue
        for t in c.get("types") or []:
            by_type.setdefault(t, c)

    def name(t, short=False):
        c = by_type.get(t)
        if not c:
            return None
        v = c.get("short_name" if short else "long_name")
        return v.strip() if isinstance(v, str) and v.strip() else None

    a = {}

    def put(k, v):
        if v and k not in a:
            a[k] = v

    put("house_number", name("street_number"))
    put("road", name("route"))
    put("neighbourhood", name("neighborhood"))
    put("suburb", name("sublocality_level_1") or name("sublocality"))
    put("city", name("locality"))
    put("town", name("postal_town") if "city" not in a else None)
    put("state_district", name("administrative_area_level_2"))
    put("state", name("administrative_area_level_1"))
    put("postcode", name("postal_code"))
    put("country", name("country"))
    cc = name("country", short=True)
    if cc:
        a["country_code"] = cc.lower()
    return a


def build_response(display_name, address, lat, lon, source, place_id=None):
    """Nominatim-compatible reverse response, so existing callers parse it
    unchanged. `source` and `licence` identify the data as Google Maps
    content (attribution / debugging)."""
    resp = {
        "place_id": 0,
        "licence": "Data (c) Google Maps",
        "lat": "%.7f" % lat,
        "lon": "%.7f" % lon,
        "display_name": display_name,
        "address": {k: str(v) for k, v in (address or {}).items()},
        "source": source,
    }
    if place_id:
        resp["google_place_id"] = str(place_id)
    return resp


class _Flight:
    __slots__ = ("event", "result")

    def __init__(self):
        self.event = threading.Event()
        self.result = None


# --------------------------------------------------------------------------
# the facade geo-override.py talks to
# --------------------------------------------------------------------------
class GeoFallback:
    def __init__(self, cfg=None, sleep=time.sleep, start_background=None):
        self.cfg = cfg or Config()
        self.metrics = Metrics()
        self.breaker = CircuitBreaker(self.cfg)
        self.redis = RedisStore(self.cfg, self.metrics)
        self.db = DbStore(self.cfg, self.metrics)
        self._sleep = sleep
        self._sem = threading.BoundedSemaphore(self.cfg.google_max_concurrency)
        self._inflight = {}
        self._inflight_lock = threading.Lock()
        self._stop = threading.Event()
        # After the daily cap / limit refuses a reservation, skip the DB
        # round-trip for a while instead of asking again on every request.
        self._quota_block_until = 0.0
        self.started = time.time()
        self._init_quota()
        if self.cfg.background if start_background is None else start_background:
            threading.Thread(target=self._background, name="geo-fallback-bg", daemon=True).start()
        log("INFO", "geo_fallback_started", version=VERSION, **self.cfg.public())

    # -- keys ----------------------------------------------------------------
    def cell(self, lat, lon, p=None):
        p = self.cfg.precision if p is None else p
        q = Decimal(1).scaleb(-p)
        la = int(Decimal(repr(float(lat))).quantize(q, rounding=ROUND_HALF_UP).scaleb(p))
        lo = int(Decimal(repr(float(lon))).quantize(q, rounding=ROUND_HALF_UP).scaleb(p))
        return p, la, lo

    @staticmethod
    def cache_key(p, la, lo):
        return "%s:c:%d:%d:%d" % (KEY_PREFIX, p, la, lo)

    @staticmethod
    def locality_key(p, la, lo):
        return "%s:l:%d:%d:%d" % (KEY_PREFIX, p, la, lo)

    @staticmethod
    def lock_key(p, la, lo, kind="addr"):
        return "%s:lock:%s:%d:%d:%d" % (KEY_PREFIX, kind, p, la, lo)

    # -- public entry point -------------------------------------------------
    def resolve(self, lat, lon, osm_failed=False):
        """Nominatim-shaped dict, or None. Never raises."""
        try:
            return self._resolve(lat, lon, osm_failed)
        except Exception as e:
            self.metrics.inc("fallback_internal_errors")
            log("ERROR", "fallback_internal_error", error=type(e).__name__, detail=str(e)[:200])
            return None

    def _resolve(self, lat, lon, osm_failed):
        if not valid_coords(lat, lon):
            self.metrics.inc("invalid_coords")
            return None
        self.metrics.inc("fallback_lookups")
        p, la, lo = self.cell(lat, lon)
        ck = self.cache_key(p, la, lo)

        hit = self._from_caches(p, la, lo, ck)
        if hit is not None:
            return hit or None          # {} = known negative

        if osm_failed and not self.cfg.google_on_osm_failure:
            self.metrics.inc("google_skipped_osm_failure")
            self.metrics.inc("failed_lookups")
            return None

        if self.cfg.google_scope == "india" and not in_india_box(lat, lon):
            self.metrics.inc("google_skipped_out_of_scope")     # cached answers above still served
            self.metrics.inc("failed_lookups")
            return None

        resp = self._coalesced(ck, lambda: self._google_path(p, la, lo, lat, lon, ck))
        if resp is None:
            self.metrics.inc("failed_lookups")
            return None
        return json.loads(json.dumps(resp))     # private copy per caller

    def _from_caches(self, p, la, lo, ck, count=True):
        """Response dict on a positive hit, {} on a negative hit, None on miss."""
        v = self.redis.get_json(ck)
        if isinstance(v, dict):
            if v.get("s") == "ok" and isinstance(v.get("resp"), dict):
                if count:
                    self.metrics.inc("redis_hits")
                resp = dict(v["resp"])
                resp["source"] = "google-cache"
                return resp
            if v.get("s") == "neg":
                if count:
                    self.metrics.inc("redis_negative_hits")
                    self.metrics.inc("failed_lookups")
                return {}
        try:
            row = self.db.get_cell(p, la, lo)
        except DbUnavailable:
            row = None
        if row is None:
            return None
        ttl = max(0, int(row["ttl_s"] or 0))
        if row["status"] == "ok":
            if count:
                self.metrics.inc("db_hits")
            rlat = row["result_lat"] if row["result_lat"] is not None else la / 10.0 ** p
            rlon = row["result_lon"] if row["result_lon"] is not None else lo / 10.0 ** p
            resp = build_response(row["formatted_address"], components_to_address(row["components"] or []),
                                  rlat, rlon, "google-cache", row["place_id"])
            self.redis.set_json(ck, {"s": "ok", "resp": resp}, min(self.cfg.redis_ttl, ttl))
            return resp
        if count:
            self.metrics.inc("db_negative_hits")
            self.metrics.inc("failed_lookups")
        self.redis.set_json(ck, {"s": "neg"}, min(self.cfg.negative_ttl, ttl))
        return {}

    # -- India: coarse OSM answer -> add the village/locality --------------
    def enrich(self, lat, lon, body):
        """`body` is a coarse Nominatim answer (no road, no village/town).
        Returns new body bytes with the village/locality name put in front of
        OSM's own tehsil/district/state, or None to send OSM's answer as is.
        Never raises."""
        try:
            return self._enrich(lat, lon, body)
        except Exception as e:
            self.metrics.inc("fallback_internal_errors")
            log("ERROR", "enrich_internal_error", error=type(e).__name__, detail=str(e)[:200])
            return None

    def _enrich(self, lat, lon, body):
        if not valid_coords(lat, lon):
            return None
        d = json.loads(body)
        a = d.get("address") if isinstance(d, dict) else None
        if not isinstance(a, dict) or a.get("country_code") != "in":
            return None
        self.metrics.inc("locality_lookups")
        name = self._locality(lat, lon)
        if not isinstance(name, str) or not name:
            return None
        dn = d.get("display_name") or ""
        parts = [s for s in (x.strip() for x in name.split(",")) if s and not already_named(s, dn)]
        if not parts:
            self.metrics.inc("locality_redundant")      # OSM already names it
            return None
        out = dict(d)
        out["display_name"] = "%s, %s" % (", ".join(parts), dn)
        addr = dict(a)
        addr.setdefault("village", parts[-1])          # most general part = the settlement
        if len(parts) > 1:
            addr.setdefault("suburb", parts[0])
        out["address"] = addr
        out["source"] = "osm+google-locality"
        self.metrics.inc("locality_added")
        return json.dumps(out, ensure_ascii=False).encode("utf-8")

    def _locality(self, lat, lon):
        p, la, lo = self.cell(lat, lon, self.cfg.locality_precision)
        ck = self.locality_key(p, la, lo)
        v = self._loc_from_caches(p, la, lo, ck)
        if v is not None:
            return v or None
        r = self._coalesced(ck, lambda: self._google_path(p, la, lo, lat, lon, ck, kind="loc"))
        return r or None

    def _loc_from_caches(self, p, la, lo, ck, count=True):
        """Locality name on a hit, "" on a known-negative cell, None on miss."""
        v = self.redis.get_json(ck)
        if isinstance(v, dict):
            if v.get("s") == "ok" and isinstance(v.get("loc"), str) and v["loc"]:
                if count:
                    self.metrics.inc("locality_redis_hits")
                return v["loc"]
            if v.get("s") == "neg":
                if count:
                    self.metrics.inc("locality_redis_negative_hits")
                return ""
        try:
            row = self.db.get_cell(p, la, lo, provider=LOCALITY_PROVIDER)
        except DbUnavailable:
            row = None
        if row is None:
            return None
        ttl = max(0, int(row["ttl_s"] or 0))
        if row["status"] == "ok" and row["formatted_address"]:
            if count:
                self.metrics.inc("locality_db_hits")
            self.redis.set_json(ck, {"s": "ok", "loc": row["formatted_address"]}, min(self.cfg.redis_ttl, ttl))
            return row["formatted_address"]
        if count:
            self.metrics.inc("locality_db_negative_hits")
        self.redis.set_json(ck, {"s": "neg"}, min(self.cfg.negative_ttl, ttl))
        return ""

    def _accept_locality(self, p, la, lo, ck, data):
        """Pull the settlement name out of Google's answer. Only names Google
        actually returned are used; plus codes and street parts are not, since
        the name is reused across the whole ~1 km cell."""
        comp, pid, country = {}, None, None
        for r in data.get("results") or []:
            if not isinstance(r, dict):
                continue
            # keep the place_id of the settlement itself - it is the one piece
            # of Google content that may be stored indefinitely
            if pid is None and isinstance(r.get("place_id"), str) and \
                    set(r.get("types") or []) & {"locality", "sublocality", "sublocality_level_1"}:
                pid = r["place_id"]
            for c in r.get("address_components") or []:
                if not isinstance(c, dict):
                    continue
                nm = c.get("long_name")
                if not isinstance(nm, str) or not nm.strip():
                    continue
                for t in c.get("types") or []:
                    if t == "country" and country is None:
                        country = (c.get("short_name") or "").upper()
                    if t not in comp:
                        comp[t] = nm.strip()
        if country != "IN":
            return None
        parts = []
        for t in ("sublocality_level_1", "locality"):
            v = comp.get(t)
            if v and v.casefold() not in (x.casefold() for x in parts):
                parts.append(v)
        if not parts:
            return None
        name = ", ".join(parts)
        if self.cfg.retention_days > 0:
            ttl = self.cfg.retention_days * 86400
            rec = {"status": "ok", "formatted_address": name, "place_id": pid, "quality": 2,
                   "components": [{"types": [t], "long_name": comp[t]} for t in
                                  ("sublocality_level_1", "locality", "administrative_area_level_3",
                                   "administrative_area_level_2", "administrative_area_level_1", "postal_code")
                                  if t in comp]}
            try:
                self.db.upsert(p, la, lo, rec, ttl, provider=LOCALITY_PROVIDER)
            except DbUnavailable:
                pass
            self.redis.set_json(ck, {"s": "ok", "loc": name}, min(self.cfg.redis_ttl, ttl))
        return name

    # -- coalescing ----------------------------------------------------------
    def _coalesced(self, key, fn):
        """Concurrent callers for the same cell in this process share one
        Google call (single-flight)."""
        with self._inflight_lock:
            f = self._inflight.get(key)
            leader = f is None
            if leader:
                f = self._inflight[key] = _Flight()
        if not leader:
            self.metrics.inc("coalesced_local")
            f.event.wait(self._call_budget() + self.cfg.coalesce_wait)
            return f.result
        try:
            f.result = fn()
        finally:
            with self._inflight_lock:
                self._inflight.pop(key, None)
            f.event.set()
        return f.result

    def _call_budget(self):
        return (self.cfg.google_timeout * self.cfg.google_max_attempts
                + self.cfg.google_backoff_base * (2 ** self.cfg.google_max_attempts) + 0.5)

    # -- Google ----------------------------------------------------------------
    def _google_gate(self):
        if not self.cfg.google_enabled:
            return "disabled"
        if not self.cfg.google_api_key:
            return "no_key"
        if not self.db.available:
            return "db_unavailable"     # no way to reserve a unit -> fail closed
        if time.monotonic() < self._quota_block_until:
            return "quota_exhausted"    # refused moments ago; don't re-ask the DB per request
        if not self.breaker.allow():
            return "breaker_open"
        return None

    def _google_path(self, p, la, lo, lat, lon, ck, kind="addr"):
        """kind 'addr': full address for a point Nominatim has nothing for.
        kind 'loc': village/locality name for a coarse Indian OSM answer.
        Both share the same gate, counter, breaker, lock and coalescing."""
        cache_fn = self._from_caches if kind == "addr" else self._loc_from_caches
        blocked = self._google_gate()
        if blocked:
            self.metrics.inc("google_skipped_" + blocked)
            return None
        lk = self.lock_key(p, la, lo, kind)
        token = self.redis.acquire_lock(lk, self.cfg.lock_ttl_ms)
        if token is False:
            # Another process is resolving this cell right now - wait for its
            # result instead of paying for a duplicate request.
            self.metrics.inc("coalesced_remote")
            deadline = time.monotonic() + self.cfg.coalesce_wait
            while time.monotonic() < deadline:
                self._sleep(0.1)
                v = cache_fn(p, la, lo, ck, count=False)
                if v is not None:
                    return v or None
            return None
        try:
            # double-check: someone may have stored it between our miss and the lock
            v = cache_fn(p, la, lo, ck, count=False)
            if v is not None:
                return v or None
            return self._call_google(p, la, lo, lat, lon, ck, kind)
        finally:
            if token:
                self.redis.release_lock(lk, token)

    def _call_google(self, p, la, lo, lat, lon, ck, kind="addr"):
        if not self._sem.acquire(timeout=1.0):
            self.metrics.inc("google_skipped_busy")
            return None
        try:
            deadline = time.monotonic() + self._call_budget()
            for attempt in range(self.cfg.google_max_attempts):
                if attempt:
                    delay = random.uniform(0, self.cfg.google_backoff_base * (2 ** attempt))   # full jitter
                    if time.monotonic() + delay + self.cfg.google_timeout > deadline:
                        break
                    self._sleep(delay)
                    if not self.breaker.allow():
                        self.metrics.inc("google_skipped_breaker_open")
                        break
                    self.metrics.inc("google_retries")

                try:
                    ok, info = self.db.reserve_google()
                except DbUnavailable:
                    self.metrics.inc("google_skipped_db_unavailable")
                    return None
                if not ok:
                    self.metrics.inc("google_skipped_" + info)
                    if info == "hard_limit":
                        self._on_limit_reached()
                    self._quota_block_until = time.monotonic() + 60.0
                    return None
                if info["used"] >= self.cfg.hard_limit:
                    self._on_limit_reached()     # this reservation was the last one

                outcome, data, ms, err, detail = self._google_request(lat, lon)
                self.metrics.inc("google_requests")
                self.metrics.latency(ms)

                if outcome == "ok":
                    self.breaker.success()
                    if kind == "loc":
                        resp = self._accept_locality(p, la, lo, ck, data)
                        if resp is None:
                            self.metrics.inc("locality_google_none")
                            self._store_negative(p, la, lo, ck, kind)
                        else:
                            self.metrics.inc("google_success")
                            self.metrics.inc("locality_google")
                        return resp
                    resp = self._accept(p, la, lo, lat, lon, ck, data)
                    if resp is None:
                        self.metrics.inc("google_invalid_response")
                    else:
                        self.metrics.inc("google_success")
                    return resp
                if outcome == "zero_results":
                    self.breaker.success()          # the API is healthy; there is just no address
                    self.metrics.inc("google_zero_results")
                    self._store_negative(p, la, lo, ck, kind)
                    return None
                self.metrics.inc("google_error_" + err)
                log("WARN", "google_error", kind=err, lookup=kind, outcome=outcome, attempt=attempt + 1,
                    cell=coarse(lat, lon), detail=detail)
                if outcome == "config_error":
                    self.breaker.config_error()
                    self.db.event("ERROR", "google_config_error", "Google Geocoding rejected the request",
                                  {"kind": err, "lookup": kind, "detail": detail})
                    return None
                if outcome == "invalid_request":
                    self.breaker.success()          # Google answered; the request was the problem
                    return None
                self.breaker.failure()               # retryable
            return None
        finally:
            self._sem.release()

    def _google_request(self, lat, lon):
        """(outcome, data, ms, kind, detail). outcome: ok | zero_results |
        retryable | config_error | invalid_request."""
        params = {"latlng": "%.7f,%.7f" % (lat, lon), "key": self.cfg.google_api_key,
                  "language": self.cfg.google_language}
        req = urllib.request.Request(self.cfg.google_url + "?" + urllib.parse.urlencode(params),
                                     headers={"Accept": "application/json",
                                              "User-Agent": "acumen-geo-fallback/" + VERSION})
        t0 = time.perf_counter()
        ms = lambda: (time.perf_counter() - t0) * 1000.0
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.google_timeout) as r:
                body = r.read(512 * 1024)
        except urllib.error.HTTPError as e:
            code = e.code
            if code == 429 or code >= 500:
                return "retryable", None, ms(), "http_%d" % code, None
            if code in (401, 403, 404):
                return "config_error", None, ms(), "http_%d" % code, None
            return "invalid_request", None, ms(), "http_%d" % code, None
        except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError, OSError) as e:
            return "retryable", None, ms(), "network", type(e).__name__
        elapsed = ms()
        try:
            data = json.loads(body)
            status = data.get("status")
        except Exception:
            return "retryable", None, elapsed, "bad_json", None
        detail = (data.get("error_message") or "")[:200] or None
        if status == "OK":
            return "ok", data, elapsed, "ok", None
        if status == "ZERO_RESULTS":
            return "zero_results", data, elapsed, "zero_results", None
        if status in ("REQUEST_DENIED", "OVER_DAILY_LIMIT"):
            return "config_error", None, elapsed, status.lower(), detail
        if status == "INVALID_REQUEST":
            return "invalid_request", None, elapsed, "invalid_request", detail
        if status in ("OVER_QUERY_LIMIT", "UNKNOWN_ERROR"):
            return "retryable", None, elapsed, status.lower(), detail
        return "retryable", None, elapsed, "unexpected_status", str(status)[:40]

    def _pick(self, results, lat, lon):
        for r in results or []:
            if not isinstance(r, dict):
                continue
            fa = r.get("formatted_address")
            if not isinstance(fa, str) or not fa.strip():
                continue
            types = set(r.get("types") or [])
            if types and types <= {"plus_code"}:
                continue                         # a plus code is not an address
            geo = r.get("geometry") or {}
            loc = geo.get("location") or {}
            rl, rn = loc.get("lat"), loc.get("lng")
            if not (isinstance(rl, (int, float)) and isinstance(rn, (int, float))
                    and math.isfinite(rl) and math.isfinite(rn)):
                continue
            lt = geo.get("location_type")
            if lt in PRECISE_LOCATION_TYPES and haversine_m(lat, lon, rl, rn) > self.cfg.max_precise_distance_m:
                continue                         # a "precise" match that far away is wrong
            return r
        return None

    def _accept(self, p, la, lo, lat, lon, ck, data):
        r = self._pick(data.get("results"), lat, lon)
        if r is None:
            return None
        geo = r["geometry"]
        lt = geo.get("location_type")
        rec = {
            "status": "ok",
            "formatted_address": r["formatted_address"].strip(),
            "components": r.get("address_components") or [],
            "place_id": r.get("place_id") if isinstance(r.get("place_id"), str) else None,
            "location_type": lt,
            "result_types": [t for t in (r.get("types") or []) if isinstance(t, str)],
            "result_lat": float(geo["location"]["lat"]),
            "result_lon": float(geo["location"]["lng"]),
            "quality": LOCATION_QUALITY.get(lt, 1),
        }
        resp = build_response(rec["formatted_address"], components_to_address(rec["components"]),
                              rec["result_lat"], rec["result_lon"], "google", rec["place_id"])
        if self.cfg.retention_days > 0:
            ttl = self.cfg.retention_days * 86400
            try:
                self.db.upsert(p, la, lo, rec, ttl)
            except DbUnavailable:
                pass
            self.redis.set_json(ck, {"s": "ok", "resp": resp}, min(self.cfg.redis_ttl, ttl))
        return resp

    def _store_negative(self, p, la, lo, ck, kind="addr"):
        ttl = self.cfg.negative_ttl
        try:
            self.db.upsert(p, la, lo, {"status": "zero_results", "quality": -1}, ttl,
                           provider="google" if kind == "addr" else LOCALITY_PROVIDER)
        except DbUnavailable:
            pass
        self.redis.set_json(ck, {"s": "neg"}, ttl)

    # -- hard limit --------------------------------------------------------
    def _init_quota(self):
        try:
            self.db.ensure_quota_row()
            q = self.db.quota()
            if q and q["used"] >= self.cfg.hard_limit:
                self._on_limit_reached()
        except DbUnavailable:
            log("WARN", "quota_init_deferred", reason="db_unavailable")

    def _on_limit_reached(self):
        try:
            used = self.db.mark_limit_reached()
        except DbUnavailable:
            return
        if used is None:
            return      # already disabled and alerted earlier
        msg = alert_message(self.cfg.hard_limit)
        log("CRITICAL", "google_hard_limit_reached", message=msg, used=used, hard_limit=self.cfg.hard_limit)
        self.db.event("CRITICAL", "google_hard_limit_reached", msg, {"used": used, "hard_limit": self.cfg.hard_limit})
        if self.cfg.alert_webhook_url:
            threading.Thread(target=self._webhook, args=(msg,), daemon=True).start()

    def _webhook(self, msg):
        try:
            body = json.dumps({"text": msg, "service": "geo-fallback"}).encode()
            req = urllib.request.Request(self.cfg.alert_webhook_url, data=body,
                                         headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=5).close()
        except Exception as e:
            log("WARN", "alert_webhook_failed", error=type(e).__name__)

    # -- background ----------------------------------------------------------
    def _background(self):
        last_summary = last_scrub = time.monotonic()
        while not self._stop.wait(30):
            d = self.metrics.take_unflushed()
            if d and not self.redis.hincr_many(KEY_PREFIX + ":metrics", d):
                self.metrics.restore_unflushed(d)
            now = time.monotonic()
            if now - last_summary >= 300:
                last_summary = now
                c, lat = self.metrics.snapshot()
                log("INFO", "geo_fallback_summary", counters=c, google_latency_ms=lat, **derived(c))
            if now - last_scrub >= 3600:
                last_scrub = now
                try:
                    n = self.db.scrub_expired()
                    if n:
                        log("INFO", "google_content_scrubbed", rows=n)
                except DbUnavailable:
                    pass

    def stop(self):
        self._stop.set()

    # -- monitoring ----------------------------------------------------------
    def status(self):
        c, lat = self.metrics.snapshot()
        out = {
            "service": "geo-fallback", "version": VERSION,
            "uptime_s": int(time.time() - self.started),
            "config": self.cfg.public(),
            "counters_since_start": c,
            "derived_since_start": derived(c),
            "google": {"latency_ms": lat, "breaker": self.breaker.snapshot()},
            "redis": {"available": self.redis.available},
            "db": {"available": self.db.available},
        }
        cum = self.redis.hgetall(KEY_PREFIX + ":metrics")
        if cum is not None:
            for k, v in self.metrics.peek_unflushed().items():   # include not-yet-flushed deltas
                cum[k] = cum.get(k, 0) + v
            out["counters_cumulative"] = cum
            out["derived_cumulative"] = derived(cum)
        g = out["google"]
        try:
            q = self.db.quota()
        except DbUnavailable:
            q = None
        if q:
            used = int(q["used"])
            g.update({
                "requests_total": used,
                "hard_limit": self.cfg.hard_limit,
                "remaining": max(0, self.cfg.hard_limit - used),
                "usage_pct": round(100.0 * used / self.cfg.hard_limit, 4) if self.cfg.hard_limit else 100.0,
                "day": str(q["day"]), "day_used": int(q["day_used"]),
                "daily_limit": self.cfg.daily_limit or None,
                "disabled_at": q["disabled_at"], "disabled_reason": q["disabled_reason"],
                "alert_sent_at": q["alert_sent_at"],
            })
            try:
                out["db"]["cache_rows"] = self.db.cache_stats()
            except DbUnavailable:
                pass
        br = self.breaker.snapshot()
        if not self.cfg.google_enabled:
            state = "disabled"
        elif q is None:
            state = "unknown_db_unavailable"
        elif q["disabled_at"] is not None or int(q["used"]) >= self.cfg.hard_limit:
            state = "disabled_limit_reached" if (q["disabled_reason"] or "hard_limit") == "hard_limit" else "disabled_" + q["disabled_reason"]
        elif not self.cfg.google_api_key:
            state = "disabled_no_key"
        elif br["state"] == "open":
            state = "paused_" + (br["reason"] or "transient")
        else:
            state = "enabled"
        g["status"] = state
        return out

    def check_token(self, presented):
        return bool(self.cfg.status_token) and isinstance(presented, str) and \
            hmac.compare_digest(presented.encode(), self.cfg.status_token.encode())


def from_env(env=None):
    """GeoFallback when GEO_FALLBACK_ENABLED is on, else None (= the service
    behaves exactly as it did before this module existed)."""
    cfg = Config(env)
    if not cfg.fallback_enabled:
        return None
    return GeoFallback(cfg)
