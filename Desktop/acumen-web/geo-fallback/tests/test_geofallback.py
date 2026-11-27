#!/usr/bin/env python3
"""
Tests for geofallback.py and its hook in geo-override.py.

Runs against REAL Redis and Postgres, but only isolated test resources:
  GEO_TEST_DB_DSN    must point at database `geocoding_test`
  GEO_TEST_REDIS_URL must point at Redis logical db 15
Google and Nominatim are local fake HTTP servers - no real quota is used.
The suite aborts before touching anything if either guard fails.

  GEO_TEST_DB_DSN=... GEO_TEST_REDIS_URL=... python3 -m unittest -v tests/test_geofallback.py
"""
import importlib.util
import json
import multiprocessing
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

import psycopg2  # noqa: E402
import psycopg2.errors  # noqa: E402
import psycopg2.extras  # noqa: E402
import redis  # noqa: E402

import geofallback as gf  # noqa: E402

TEST_DSN = os.environ.get("GEO_TEST_DB_DSN", "")
TEST_REDIS = os.environ.get("GEO_TEST_REDIS_URL", "")


def _guard():
    if not TEST_DSN or not TEST_REDIS:
        raise SystemExit("GEO_TEST_DB_DSN and GEO_TEST_REDIS_URL are required")
    conn = psycopg2.connect(TEST_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            name = cur.fetchone()[0]
    finally:
        conn.close()
    if name != "geocoding_test":
        raise SystemExit("refusing to run: test DSN points at %r, not geocoding_test" % name)
    if redis.Redis.from_url(TEST_REDIS).connection_pool.connection_kwargs.get("db") != 15:
        raise SystemExit("refusing to run: GEO_TEST_REDIS_URL must use Redis db 15")


_guard()

# ---------------------------------------------------------------------------
# fakes
# ---------------------------------------------------------------------------


class FakeServer:
    """Scripted local HTTP server. script(query) -> (status, body, delay_s)."""

    def __init__(self):
        self.calls = []
        self.lock = threading.Lock()
        self.script = lambda q: (200, {}, 0)
        outer = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def do_GET(self):
                q = {k: v[0] for k, v in urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query).items()}
                with outer.lock:
                    outer.calls.append(q)
                code, body, delay = outer.script(q)
                if delay:
                    time.sleep(delay)
                b = body if isinstance(body, bytes) else json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.httpd.daemon_threads = True
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.url = "http://127.0.0.1:%d" % self.httpd.server_address[1]

    def reset(self, script):
        with self.lock:
            self.calls = []
        self.script = script

    @property
    def n(self):
        with self.lock:
            return len(self.calls)


GOOGLE = FakeServer()
NOMINATIM = FakeServer()
GOOGLE_URL = GOOGLE.url + "/maps/api/geocode/json"

NOMI_OK = json.dumps({
    "place_id": 123, "licence": "Data (c) OpenStreetMap contributors", "osm_type": "way", "osm_id": 9,
    "lat": "28.5355000", "lon": "77.3910000",
    "display_name": "Sector 18, Noida, Gautam Buddha Nagar, Uttar Pradesh, 201301, India",
    "address": {"suburb": "Sector 18", "city": "Noida", "state": "Uttar Pradesh", "postcode": "201301",
                "country": "India", "country_code": "in"},
    "boundingbox": ["28.53", "28.54", "77.39", "77.40"]}).encode()
NOMI_MISS = b'{"error":"Unable to geocode"}'          # the real 29-byte body


def nomi_ok(q):
    return 200, NOMI_OK, 0


def nomi_miss(q):
    return 200, NOMI_MISS, 0


DUBAI = (25.2966, 55.3818)
DOHA = (25.3161, 51.4990)


def g_ok(addr="Sheikh Zayed Rd - Dubai - United Arab Emirates", lt="ROOFTOP", pid="ChIJ_test_place",
         types=("street_address",), delay=0):
    def script(q):
        lat, lng = (float(x) for x in q["latlng"].split(","))
        return 200, {"status": "OK", "results": [{
            "formatted_address": addr, "place_id": pid, "types": list(types),
            "geometry": {"location": {"lat": lat, "lng": lng}, "location_type": lt},
            "address_components": [
                {"long_name": "Sheikh Zayed Road", "short_name": "E11", "types": ["route"]},
                {"long_name": "Dubai", "short_name": "Dubai", "types": ["locality", "political"]},
                {"long_name": "Dubai", "short_name": "DU", "types": ["administrative_area_level_1", "political"]},
                {"long_name": "United Arab Emirates", "short_name": "AE", "types": ["country", "political"]},
            ]}]}, delay
    return script


def g_status(status, code=200):
    return lambda q: (code, {"status": status, "results": [], "error_message": "test"}, 0)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def make_cfg(**over):
    env = {
        "GEO_FALLBACK_ENABLED": "1", "GEO_GOOGLE_ENABLED": "1",
        "GEO_GOOGLE_API_KEY": "test-key-not-real", "GEO_GOOGLE_URL": GOOGLE_URL,
        "GEO_REDIS_URL": TEST_REDIS, "GEO_DB_DSN": TEST_DSN,
        "GEO_BACKGROUND_TASKS": "0", "GEO_GOOGLE_BACKOFF_BASE_S": "0.01",
        "GEO_STATUS_TOKEN": "t0k-test", "GEO_GOOGLE_DAILY_LIMIT": "0",
    }
    env.update({k: str(v) for k, v in over.items()})
    cfg = gf.Config(env)
    assert "googleapis.com" not in cfg.google_url, "tests must never hit real Google"
    return cfg


def pg():
    conn = psycopg2.connect(TEST_DSN)
    conn.autocommit = True
    return conn


def q1(sql, args=()):
    conn = pg()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, args)
            return cur.fetchall() if cur.description else None
    finally:
        conn.close()


def reset_state():
    redis.Redis.from_url(TEST_REDIS).flushdb()
    q1("TRUNCATE geocode_cache, geocode_events")
    q1("""UPDATE geocode_quota SET used=0, day=current_date, day_used=0, disabled_at=NULL,
              disabled_reason=NULL, alert_sent_at=NULL WHERE provider='google'""")


def load_geo_override():
    """Import the real geo-override.py against the fake Nominatim, with a one-
    point curated table, and serve it on a random port."""
    data = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
    json.dump([{"lat": 28.6028, "lon": 77.4480, "address": "Test Temple, Noida"}], data)
    data.close()
    os.environ.update({"GEO_OVERRIDES_PATH": data.name, "GEO_NOMINATIM_URL": NOMINATIM.url,
                       "GEO_FALLBACK_ENABLED": "0"})
    spec = importlib.util.spec_from_file_location("geo_override_under_test", os.path.join(ROOT, "geo-override.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), mod.Handler)
    httpd.daemon_threads = True
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return mod, "http://127.0.0.1:%d" % httpd.server_address[1]


MOD, SVC = load_geo_override()


def reverse(lat, lon):
    url = "%s/reverse?format=json&lat=%s&lon=%s&zoom=18&addressdetails=1&key=pk.test" % (SVC, lat, lon)
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def traccar_parse(body):
    """Mirror of the tracking platform's Nominatim parser contract: needs an
    `address` object, reads display_name and address fields with a strict
    string getter (a non-string value would throw)."""
    d = json.loads(body)
    a = d.get("address")
    if a is None:
        return None
    for k in ("house_number", "road", "suburb", "village", "town", "city", "state_district",
              "region", "state", "country_code", "postcode"):
        if k in a and not isinstance(a[k], str):
            raise TypeError("non-string address field %s" % k)
    return d.get("display_name")


class Base(unittest.TestCase):
    def setUp(self):
        reset_state()
        GOOGLE.reset(g_ok())
        NOMINATIM.reset(nomi_miss)
        self.instances = []
        MOD.FALLBACK = None

    def tearDown(self):
        MOD.FALLBACK = None
        for f in self.instances:
            f.stop()

    def fb(self, **over):
        f = gf.GeoFallback(make_cfg(**over), start_background=False)
        self.instances.append(f)
        return f

    def install(self, **over):
        MOD.FALLBACK = self.fb(**over)
        return MOD.FALLBACK

    def used(self):
        return q1("SELECT used FROM geocode_quota WHERE provider='google'")[0]["used"]


# ---------------------------------------------------------------------------
# 1-6: lookup order
# ---------------------------------------------------------------------------


class LookupOrder(Base):
    def test_01_osm_valid_google_never_called(self):
        NOMINATIM.reset(nomi_ok)
        self.install()
        code, body = reverse(28.5355, 77.3910)
        self.assertEqual(code, 200)
        self.assertEqual(body, NOMI_OK, "OSM answer must pass through byte-for-byte")
        self.assertEqual(GOOGLE.n, 0)
        self.assertEqual(self.used(), 0)
        self.assertEqual(MOD.FALLBACK.metrics.snapshot()[0].get("osm_hits"), 1)

    def test_02_osm_miss_redis_hit_google_never_called(self):
        f = self.install()
        p, la, lo = f.cell(*DUBAI)
        seeded = gf.build_response("Seeded From Redis, Dubai", {"city": "Dubai"}, DUBAI[0], DUBAI[1], "google")
        f.redis.set_json(f.cache_key(p, la, lo), {"s": "ok", "resp": seeded}, 600)
        code, body = reverse(*DUBAI)
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["display_name"], "Seeded From Redis, Dubai")
        self.assertEqual(GOOGLE.n, 0)
        self.assertEqual(f.metrics.snapshot()[0].get("redis_hits"), 1)

    def test_03_osm_and_redis_miss_db_hit_google_never_called(self):
        f = self.install()
        p, la, lo = f.cell(*DUBAI)
        f.db.upsert(p, la, lo, {"status": "ok", "formatted_address": "Seeded From Postgres, Dubai",
                                "components": [], "quality": 4, "result_lat": DUBAI[0],
                                "result_lon": DUBAI[1]}, 3600)
        code, body = reverse(*DUBAI)
        self.assertEqual(json.loads(body)["display_name"], "Seeded From Postgres, Dubai")
        self.assertEqual(GOOGLE.n, 0)
        self.assertEqual(f.metrics.snapshot()[0].get("db_hits"), 1)
        ttl = redis.Redis.from_url(TEST_REDIS).ttl(f.cache_key(p, la, lo))
        self.assertTrue(0 < ttl <= 3600, "DB hit must back-fill Redis without outliving the row (ttl=%s)" % ttl)

    def test_04_all_miss_google_called_when_enabled(self):
        self.install()
        code, body = reverse(*DUBAI)
        d = json.loads(body)
        self.assertEqual(code, 200)
        self.assertEqual(d["display_name"], "Sheikh Zayed Rd - Dubai - United Arab Emirates")
        self.assertEqual(d["source"], "google")
        self.assertEqual(GOOGLE.n, 1)
        self.assertEqual(self.used(), 1)

    def test_04b_google_disabled_flag_means_no_call(self):
        self.install(GEO_GOOGLE_ENABLED="0")
        code, body = reverse(*DUBAI)
        self.assertEqual(body, NOMI_MISS, "no fallback result -> original Nominatim body, unchanged")
        self.assertEqual(GOOGLE.n, 0)

    def test_05_success_is_cached_and_persisted_with_expiry(self):
        f = self.install()
        reverse(*DUBAI)
        p, la, lo = f.cell(*DUBAI)
        ttl = redis.Redis.from_url(TEST_REDIS).ttl(f.cache_key(p, la, lo))
        self.assertTrue(0 < ttl <= 7 * 86400, ttl)
        row = q1("""SELECT status, formatted_address, place_id, quality,
                           EXTRACT(EPOCH FROM (expires_at - now())) AS left_s
                      FROM geocode_cache WHERE lat_key=%s AND lon_key=%s""", (la, lo))[0]
        self.assertEqual(row["status"], "ok")
        self.assertEqual(row["place_id"], "ChIJ_test_place")
        self.assertEqual(row["quality"], 4)
        self.assertAlmostEqual(float(row["left_s"]), 30 * 86400, delta=120,
                               msg="Google content must carry the 30-day retention expiry")

    def test_05b_retention_zero_stores_nothing(self):
        f = self.install(GEO_GOOGLE_RETENTION_DAYS=0)
        code, body = reverse(*DUBAI)
        self.assertEqual(json.loads(body)["source"], "google")
        self.assertEqual(q1("SELECT count(*) AS n FROM geocode_cache")[0]["n"], 0)
        p, la, lo = f.cell(*DUBAI)
        self.assertFalse(redis.Redis.from_url(TEST_REDIS).exists(f.cache_key(p, la, lo)))

    def test_06_repeat_and_same_cell_reuse_without_google(self):
        self.install()
        reverse(*DUBAI)
        reverse(*DUBAI)
        reverse(DUBAI[0] + 0.00001, DUBAI[1] - 0.00002)       # same 4-dp cell (~1-2 m away)
        self.assertEqual(GOOGLE.n, 1)

    def test_06b_cell_key_is_deterministic(self):
        f = self.fb()
        self.assertEqual(f.cell(25.29665, 55.38184), f.cell(25.29665, 55.38184))
        self.assertEqual(f.cell(25.29664, 55.3818), (4, 252966, 553818))
        self.assertEqual(f.cell(-6.90405, 39.34219), (4, -69041, 393422))


# ---------------------------------------------------------------------------
# 7: concurrency
# ---------------------------------------------------------------------------


class Concurrency(Base):
    def test_07_concurrent_identical_requests_one_google_call_one_row(self):
        GOOGLE.reset(g_ok(delay=0.4))
        self.install()
        out = []

        def go():
            out.append(reverse(*DUBAI))

        ts = [threading.Thread(target=go) for _ in range(25)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        self.assertEqual(GOOGLE.n, 1, "25 identical concurrent lookups must cost one Google call")
        self.assertEqual(q1("SELECT count(*) AS n FROM geocode_cache")[0]["n"], 1)
        self.assertEqual({json.loads(b)["display_name"] for _, b in out},
                         {"Sheikh Zayed Rd - Dubai - United Arab Emirates"})

    def test_07b_two_workers_share_the_redis_lock(self):
        GOOGLE.reset(g_ok(delay=0.4))
        a, b = self.fb(), self.fb()           # two independent "processes"
        res = []
        ts = [threading.Thread(target=lambda f=f: res.append(f.resolve(*DUBAI))) for f in (a, b) * 6]
        [t.start() for t in ts]
        [t.join() for t in ts]
        self.assertEqual(GOOGLE.n, 1)
        self.assertTrue(all(r and r["display_name"] for r in res))


# ---------------------------------------------------------------------------
# 8-9: dependency failures
# ---------------------------------------------------------------------------


class Failures(Base):
    def test_08_redis_unavailable_service_continues(self):
        self.install(GEO_REDIS_URL="redis://127.0.0.1:1/15")       # nothing listens there
        t0 = time.monotonic()
        code, body = reverse(*DUBAI)
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["source"], "google")
        code, body = reverse(*DUBAI)                                # now from Postgres
        self.assertEqual(json.loads(body)["source"], "google-cache")
        self.assertEqual(GOOGLE.n, 1)
        self.assertLess(time.monotonic() - t0, 3.0)
        self.assertEqual(MOD.FALLBACK.metrics.snapshot()[0].get("db_hits"), 1)

    def test_08b_db_unavailable_google_fails_closed(self):
        f = self.install(GEO_DB_DSN="host=127.0.0.1 port=1 dbname=x user=x connect_timeout=1")
        code, body = reverse(*DUBAI)
        self.assertEqual(body, NOMI_MISS)
        self.assertEqual(GOOGLE.n, 0, "without the counter no Google request may be sent")
        self.assertGreaterEqual(f.metrics.snapshot()[0].get("google_skipped_db_unavailable", 0), 1)

    def _osm_times_out(self):
        orig = MOD.proxy

        def boom(path):
            raise socket.timeout("timed out")
        MOD.proxy = boom
        self.addCleanup(setattr, MOD, "proxy", orig)

    def test_09_osm_timeout_default_policy_no_google(self):
        self.install()
        self._osm_times_out()
        code, body = reverse(*DUBAI)
        self.assertEqual(code, 502, "nothing cached -> the pre-existing 502 behaviour, unchanged")
        self.assertEqual(GOOGLE.n, 0, "an OSM outage must not stampede Google by default")

    def test_09b_osm_timeout_served_from_cache(self):
        f = self.install()
        p, la, lo = f.cell(*DUBAI)
        f.db.upsert(p, la, lo, {"status": "ok", "formatted_address": "Cached During Outage",
                                "components": [], "quality": 2, "result_lat": DUBAI[0],
                                "result_lon": DUBAI[1]}, 3600)
        self._osm_times_out()
        code, body = reverse(*DUBAI)
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["display_name"], "Cached During Outage")
        self.assertEqual(GOOGLE.n, 0)

    def test_09c_osm_timeout_google_when_opted_in(self):
        self.install(GEO_GOOGLE_ON_OSM_FAILURE="1")
        self._osm_times_out()
        code, body = reverse(*DUBAI)
        self.assertEqual(code, 200)
        self.assertEqual(GOOGLE.n, 1)

    def test_09d_osm_5xx_is_failure_not_miss(self):
        NOMINATIM.reset(lambda q: (503, b'{"error":"busy"}', 0))
        MOD.FALLBACK = None
        old = reverse(*DUBAI)                  # whatever the service did before
        self.install()
        self.assertEqual(reverse(*DUBAI), old, "an OSM 5xx is handled exactly as before")
        self.assertEqual(GOOGLE.n, 0, "a 5xx is an outage, not a coverage gap")


# ---------------------------------------------------------------------------
# 10-11: Google outcomes, retries, breaker
# ---------------------------------------------------------------------------


class GoogleOutcomes(Base):
    def test_10_zero_results_never_stored_as_success(self):
        GOOGLE.reset(g_status("ZERO_RESULTS"))
        self.install()
        code, body = reverse(*DUBAI)
        self.assertEqual(body, NOMI_MISS)
        self.assertEqual(q1("SELECT count(*) AS n FROM geocode_cache WHERE status='ok'")[0]["n"], 0)
        self.assertEqual(q1("SELECT status FROM geocode_cache")[0]["status"], "zero_results")
        reverse(*DUBAI)
        self.assertEqual(GOOGLE.n, 1, "a known-empty cell is not re-asked within the negative TTL")

    def test_10b_negative_never_overwrites_good_row(self):
        f = self.fb()
        p, la, lo = f.cell(*DUBAI)
        f.db.upsert(p, la, lo, {"status": "ok", "formatted_address": "Good Address", "components": [],
                                "quality": 3, "result_lat": 1.0, "result_lon": 1.0}, 3600)
        f.db.upsert(p, la, lo, {"status": "zero_results", "quality": -1}, 3600)
        f.db.upsert(p, la, lo, {"status": "ok", "formatted_address": "Worse Address", "components": [],
                                "quality": 1, "result_lat": 1.0, "result_lon": 1.0}, 3600)
        row = q1("SELECT status, formatted_address FROM geocode_cache")[0]
        self.assertEqual((row["status"], row["formatted_address"]), ("ok", "Good Address"))

    def test_10c_plus_code_only_and_far_precise_results_rejected(self):
        GOOGLE.reset(g_ok(addr="7HQW+M6 Dubai", types=("plus_code",)))
        self.install()
        self.assertEqual(reverse(*DUBAI)[1], NOMI_MISS)
        self.assertEqual(q1("SELECT count(*) AS n FROM geocode_cache WHERE status='ok'")[0]["n"], 0)

        def far(q):
            code, body, d = g_ok()(q)
            body["results"][0]["geometry"]["location"]["lat"] += 0.5        # ~55 km off, ROOFTOP
            return code, body, d
        GOOGLE.reset(far)
        self.assertEqual(reverse(*DOHA)[1], NOMI_MISS)

    def test_10d_db_check_constraint_rejects_empty_ok(self):
        with self.assertRaises(psycopg2.errors.CheckViolation):
            q1("""INSERT INTO geocode_cache (precision, lat_key, lon_key, provider, status, formatted_address,
                                             expires_at) VALUES (4, 1, 1, 'google', 'ok', '   ', now())""")

    def test_11_retryable_error_bounded_retries_then_breaker(self):
        GOOGLE.reset(g_status("UNKNOWN_ERROR", 503))
        f = self.install(GEO_GOOGLE_MAX_ATTEMPTS=2, GEO_BREAKER_THRESHOLD=3, GEO_BREAKER_COOLDOWN_S=1)
        reverse(*DUBAI)
        self.assertEqual(GOOGLE.n, 2, "one request + one retry, no more")
        reverse(*DOHA)                          # 3rd consecutive failure opens the breaker
        self.assertEqual(GOOGLE.n, 3)
        self.assertEqual(f.breaker.snapshot()["state"], "open")
        reverse(-6.9042, 39.3422)
        self.assertEqual(GOOGLE.n, 3, "breaker open -> no request sent")
        self.assertEqual(self.used(), 3, "every attempt, including retries, is counted")
        self.assertTrue(f.status()["google"]["status"].startswith("paused"))
        time.sleep(1.2)                         # cooldown elapses -> half-open probe
        GOOGLE.reset(g_ok())
        code, body = reverse(-6.9042, 39.3422)
        self.assertEqual(json.loads(body)["source"], "google")
        self.assertEqual(f.breaker.snapshot()["state"], "closed")

    def test_11b_request_denied_is_config_error_no_retry(self):
        GOOGLE.reset(g_status("REQUEST_DENIED"))
        f = self.install(GEO_GOOGLE_MAX_ATTEMPTS=3)
        reverse(*DUBAI)
        self.assertEqual(GOOGLE.n, 1)
        b = f.breaker.snapshot()
        self.assertEqual((b["state"], b["reason"]), ("open", "config_error"))
        self.assertEqual(q1("SELECT count(*) AS n FROM geocode_events WHERE kind='google_config_error'")[0]["n"], 1)

    def test_11c_retries_cannot_bypass_the_limit(self):
        GOOGLE.reset(g_status("UNKNOWN_ERROR", 503))
        self.install(GEO_GOOGLE_HARD_LIMIT=1, GEO_GOOGLE_MAX_ATTEMPTS=3)
        reverse(*DUBAI)
        self.assertEqual(GOOGLE.n, 1, "the retry found no unit left and was not sent")
        self.assertEqual(self.used(), 1)

    def test_11d_timeout_is_retryable_and_bounded(self):
        GOOGLE.reset(lambda q: (200, {"status": "OK", "results": []}, 1.5))
        f = self.install(GEO_GOOGLE_TIMEOUT_S=0.3, GEO_GOOGLE_MAX_ATTEMPTS=2)
        t0 = time.monotonic()
        reverse(*DUBAI)
        self.assertLess(time.monotonic() - t0, 2.5, "a slow Google must not hold the request")
        self.assertEqual(f.metrics.snapshot()[0].get("google_error_network"), 2)

    def test_11e_invalid_coordinates_never_sent(self):
        f = self.fb()
        for lat, lon in ((0.0, 0.0), (95.0, 10.0), (10.0, 200.0), (float("nan"), 1.0)):
            self.assertIsNone(f.resolve(lat, lon))
        self.assertEqual(GOOGLE.n, 0)


# ---------------------------------------------------------------------------
# 12-14: counter, limit, alert
# ---------------------------------------------------------------------------


def _reserve_worker(args):
    dsn, hard, per_thread, threads = args
    import geofallback as g
    db = g.DbStore(g.Config({"GEO_DB_DSN": dsn, "GEO_GOOGLE_HARD_LIMIT": str(hard),
                             "GEO_GOOGLE_DAILY_LIMIT": "0"}), g.Metrics())
    ok = [0]
    lock = threading.Lock()

    def run():
        for _ in range(per_thread):
            try:
                good, _ = db.reserve_google()
            except g.DbUnavailable:
                good = False
            if good:
                with lock:
                    ok[0] += 1
    ts = [threading.Thread(target=run) for _ in range(threads)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    return ok[0]


class Counter(Base):
    def test_12_counter_survives_restart(self):
        a = self.fb()
        for pt in (DUBAI, DOHA, (-6.9042, 39.3422)):
            a.resolve(*pt)
        self.assertEqual(self.used(), 3)
        a.stop()
        b = self.fb()                                  # "restarted" process
        self.assertEqual(b.status()["google"]["requests_total"], 3)
        b.resolve(29.1338, 48.1211)
        self.assertEqual(self.used(), 4)

    def test_13_many_processes_cannot_exceed_hard_limit(self):
        hard = 100
        ctx = multiprocessing.get_context("fork")
        with ctx.Pool(8) as pool:
            got = pool.map(_reserve_worker, [(TEST_DSN, hard, 40, 4)] * 8)   # 1,280 attempts
        self.assertEqual(sum(got), hard, "reservations granted across 8 processes x 4 threads")
        self.assertEqual(self.used(), hard, "persisted counter equals the limit exactly")

    def test_14_threshold_disables_immediately_alerts_once_and_persists(self):
        f = self.install(GEO_GOOGLE_HARD_LIMIT=3)
        pts = [(25.0 + i * 0.01, 55.0 + i * 0.01) for i in range(12)]
        ts = [threading.Thread(target=reverse, args=pt) for pt in pts]
        [t.start() for t in ts]
        [t.join() for t in ts]
        self.assertEqual(GOOGLE.n, 3, "exactly the limit, even under concurrency")
        ev = q1("SELECT message FROM geocode_events WHERE kind='google_hard_limit_reached'")
        self.assertEqual(len(ev), 1, "alert raised once per threshold event")
        self.assertEqual(ev[0]["message"], gf.alert_message(3))
        self.assertEqual(f.status()["google"]["status"], "disabled_limit_reached")

        MOD.FALLBACK = g = self.fb(GEO_GOOGLE_HARD_LIMIT=3)     # restart
        reverse(26.5, 56.5)
        self.assertEqual(GOOGLE.n, 3, "still disabled after restart")
        self.assertEqual(g.status()["google"]["status"], "disabled_limit_reached")
        self.assertEqual(len(q1("SELECT 1 FROM geocode_events WHERE kind='google_hard_limit_reached'")), 1)

    def test_14b_exact_default_alert_text(self):
        self.assertEqual(gf.alert_message(1000000),
                         "Google Maps Geocoding API usage has reached 1,000,000 requests. "
                         "Google fallback has been disabled.")

    def test_14c_geoctl_enable_refuses_at_limit(self):
        import geoctl
        q1("UPDATE geocode_quota SET used=5, disabled_at=now(), disabled_reason='hard_limit' WHERE provider='google'")
        saved = {k: os.environ.get(k) for k in ("GEO_DB_DSN", "GEO_GOOGLE_HARD_LIMIT")}
        os.environ.update({"GEO_DB_DSN": TEST_DSN, "GEO_GOOGLE_HARD_LIMIT": "5"})
        try:
            self.assertEqual(geoctl.main(["geoctl", "enable"]), 2)
            os.environ["GEO_GOOGLE_HARD_LIMIT"] = "10"
            self.assertEqual(geoctl.main(["geoctl", "enable"]), 0)
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        self.assertIsNone(q1("SELECT disabled_at FROM geocode_quota WHERE provider='google'")[0]["disabled_at"])

    def test_14d_daily_cap(self):
        self.install(GEO_GOOGLE_DAILY_LIMIT=2)
        for i in range(4):
            reverse(25.0 + i * 0.01, 55.0)
        self.assertEqual(GOOGLE.n, 2)


# ---------------------------------------------------------------------------
# 15: compatibility, retention, monitoring
# ---------------------------------------------------------------------------


class Compatibility(Base):
    def test_15_osm_curated_and_error_paths_identical_to_old_behaviour(self):
        NOMINATIM.reset(nomi_ok)
        MOD.FALLBACK = None
        old_ok = reverse(28.5355, 77.3910)
        old_cur = reverse(28.6028, 77.4480)
        NOMINATIM.reset(nomi_miss)
        old_miss = reverse(28.5355, 77.3910)

        GOOGLE.reset(g_status("ZERO_RESULTS"))
        self.install()
        NOMINATIM.reset(nomi_ok)
        self.assertEqual(reverse(28.5355, 77.3910), old_ok)
        self.assertEqual(reverse(28.6028, 77.4480), old_cur)
        NOMINATIM.reset(nomi_miss)
        self.assertEqual(reverse(28.5355, 77.3910), old_miss)

    def test_15b_fallback_response_matches_platform_parser(self):
        self.install()
        code, body = reverse(*DUBAI)
        self.assertEqual(code, 200)
        self.assertEqual(traccar_parse(body), "Sheikh Zayed Rd - Dubai - United Arab Emirates")
        d = json.loads(body)
        self.assertTrue(all(isinstance(v, str) for v in d["address"].values()))
        self.assertEqual(d["address"]["country_code"], "ae")
        self.assertEqual(d["address"]["city"], "Dubai")
        self.assertIsInstance(d["lat"], str)
        # cached copy has the same contract
        code, body = reverse(*DUBAI)
        self.assertEqual(traccar_parse(body), "Sheikh Zayed Rd - Dubai - United Arab Emirates")

    def test_15c_scrub_removes_google_content_keeps_place_id(self):
        f = self.fb()
        f.resolve(*DUBAI)
        q1("UPDATE geocode_cache SET expires_at = now() - interval '1 second'")
        self.assertEqual(f.db.scrub_expired(), 1)
        row = q1("SELECT status, formatted_address, components, place_id, result_lat FROM geocode_cache")[0]
        self.assertEqual(row["status"], "expired")
        self.assertIsNone(row["formatted_address"])
        self.assertIsNone(row["components"])
        self.assertIsNone(row["result_lat"])
        self.assertEqual(row["place_id"], "ChIJ_test_place")

    def test_15d_expired_row_is_not_served(self):
        f = self.fb()
        f.resolve(*DUBAI)
        q1("UPDATE geocode_cache SET expires_at = now() - interval '1 second'")
        redis.Redis.from_url(TEST_REDIS).flushdb()
        f.resolve(*DUBAI)
        self.assertEqual(GOOGLE.n, 2, "expired content is refreshed, never reused")

    def test_15e_status_endpoint_internal_token_no_secrets(self):
        f = self.install()
        reverse(*DUBAI)
        try:
            urllib.request.urlopen(SVC + "/__geo/status", timeout=5)
            self.fail("status must require the token")
        except urllib.error.HTTPError as e:
            self.assertEqual(e.code, 404)
        req = urllib.request.Request(SVC + "/__geo/status", headers={"X-Geo-Token": "t0k-test"})
        with urllib.request.urlopen(req, timeout=5) as r:
            raw = r.read().decode()
        s = json.loads(raw)
        self.assertNotIn("test-key-not-real", raw)
        self.assertNotIn("password", raw.lower())
        g = s["google"]
        self.assertEqual(g["requests_total"], 1)
        self.assertEqual(g["remaining"], 1000000 - 1)
        self.assertEqual(g["status"], "enabled")
        for k in ("osm_misses", "fallback_lookups", "google_requests", "google_success"):
            self.assertIn(k, s["counters_since_start"])
        self.assertIn("cache_hit_ratio", s["derived_since_start"])
        self.assertIsNotNone(g["latency_ms"]["p50"])

    def test_15f_fallback_off_means_module_inert(self):
        self.assertIsNone(gf.from_env({"GEO_FALLBACK_ENABLED": "0", "GEO_DB_DSN": TEST_DSN}))


# ---------------------------------------------------------------------------
# India: coarse OSM answers get the village/locality added
# ---------------------------------------------------------------------------

def nomi_coarse_body(dn="Junnar, Pune, Maharashtra, India", cc="in"):
    return json.dumps({
        "place_id": 77, "licence": "Data (c) OpenStreetMap contributors", "osm_type": "relation", "osm_id": 5,
        "lat": "19.2000000", "lon": "73.9000000", "display_name": dn,
        "address": {"county": dn.split(",")[0].strip(), "state_district": "Pune", "state": "Maharashtra",
                    "ISO3166-2-lvl4": "IN-MH", "country": "India", "country_code": cc},
        "boundingbox": ["19.1", "19.3", "73.8", "74.0"]}).encode()


NOMI_COARSE = nomi_coarse_body()
JUNNAR = (19.2512, 73.9531)          # cell (2, 1925, 7395)
JUNNAR_SAME_CELL = (19.2549, 73.9502)
JUNNAR_OTHER_CELL = (19.2712, 73.9531)


def g_loc(locality="Dingore", sub=None, country="IN", delay=0):
    def script(q):
        comps = []
        if sub:
            comps.append({"long_name": sub, "short_name": sub, "types": ["sublocality_level_1", "sublocality", "political"]})
        if locality:
            comps.append({"long_name": locality, "short_name": locality, "types": ["locality", "political"]})
        comps += [{"long_name": "Pune", "short_name": "Pune", "types": ["administrative_area_level_2", "political"]},
                  {"long_name": "Maharashtra", "short_name": "MH", "types": ["administrative_area_level_1", "political"]},
                  {"long_name": "India" if country == "IN" else "Nepal", "short_name": country, "types": ["country", "political"]}]
        lat, lng = (float(x) for x in q["latlng"].split(","))
        return 200, {"status": "OK", "results": [
            {"formatted_address": "7WFJ+M5V, Dingore, Maharashtra 412409, India", "place_id": "ChIJ_plus",
             "types": ["plus_code"], "address_components": [{"long_name": "7WFJ+M5V", "short_name": "7WFJ+M5V", "types": ["plus_code"]}] + comps,
             "geometry": {"location": {"lat": lat, "lng": lng}, "location_type": "GEOMETRIC_CENTER"}},
            {"formatted_address": "Dingore, Maharashtra 412409, India", "place_id": "ChIJ_village",
             "types": ["locality", "political"], "address_components": comps,
             "geometry": {"location": {"lat": lat, "lng": lng}, "location_type": "APPROXIMATE"}}]}, delay
    return script


class IndiaLocality(Base):
    def setUp(self):
        super().setUp()
        NOMINATIM.reset(lambda q: (200, NOMI_COARSE, 0))
        GOOGLE.reset(g_loc())

    def on(self, **over):
        over.setdefault("GEO_OSM_COARSE_FALLBACK", "1")
        over.setdefault("GEO_GOOGLE_SCOPE", "india")
        return self.install(**over)

    def test_L01_classification(self):
        self.assertEqual(gf.classify_osm(200, NOMI_COARSE), "coarse")
        self.assertEqual(gf.classify_osm(200, NOMI_OK), "ok")
        road_only = json.loads(NOMI_COARSE)
        road_only["address"]["road"] = "NH34"
        self.assertEqual(gf.classify_osm(200, json.dumps(road_only).encode()), "ok", "a highway name is enough")

    def test_L02_coarse_gets_village_prefixed_osm_kept(self):
        self.on()
        code, body = reverse(*JUNNAR)
        d, orig = json.loads(body), json.loads(NOMI_COARSE)
        self.assertEqual(d["display_name"], "Dingore, Junnar, Pune, Maharashtra, India")
        self.assertEqual(d["address"]["village"], "Dingore")
        self.assertEqual(d["source"], "osm+google-locality")
        for k in ("place_id", "osm_id", "lat", "lon", "boundingbox", "licence"):
            self.assertEqual(d[k], orig[k], "OSM field %s must be untouched" % k)
        for k, v in orig["address"].items():
            self.assertEqual(d["address"][k], v)
        self.assertEqual(traccar_parse(body), "Dingore, Junnar, Pune, Maharashtra, India")
        self.assertEqual(GOOGLE.n, 1)
        self.assertNotIn("7WFJ", body.decode(), "plus code must not leak into a cell-wide name")

    def test_L03_same_km_cell_reused_without_google(self):
        self.on()
        reverse(*JUNNAR)
        code, body = reverse(*JUNNAR_SAME_CELL)
        self.assertTrue(json.loads(body)["display_name"].startswith("Dingore, "))
        self.assertEqual(GOOGLE.n, 1)

    def test_L04_other_cell_new_call(self):
        self.on()
        reverse(*JUNNAR)
        reverse(*JUNNAR_OTHER_CELL)
        self.assertEqual(GOOGLE.n, 2)

    def test_L05_persisted_as_locality_with_expiry(self):
        self.on()
        reverse(*JUNNAR)
        row = q1("""SELECT provider, precision, lat_key, lon_key, status, formatted_address, place_id,
                           EXTRACT(EPOCH FROM (expires_at - now())) AS left_s FROM geocode_cache""")[0]
        self.assertEqual((row["provider"], row["precision"], row["lat_key"], row["lon_key"]),
                         ("google_locality", 2, 1925, 7395))
        self.assertEqual((row["status"], row["formatted_address"]), ("ok", "Dingore"))
        self.assertEqual(row["place_id"], "ChIJ_village", "the village's own place_id, not the plus code's")
        self.assertAlmostEqual(float(row["left_s"]), 30 * 86400, delta=120)

    def test_L06_survives_redis_flush_served_from_db(self):
        f = self.on()
        reverse(*JUNNAR)
        redis.Redis.from_url(TEST_REDIS).flushdb()
        code, body = reverse(*JUNNAR_SAME_CELL)
        self.assertTrue(json.loads(body)["display_name"].startswith("Dingore, "))
        self.assertEqual(GOOGLE.n, 1)
        self.assertEqual(f.metrics.snapshot()[0].get("locality_db_hits"), 1)

    def test_L07_locality_already_in_osm_left_unchanged_and_cached(self):
        GOOGLE.reset(g_loc("Junnar"))
        self.on()
        self.assertEqual(reverse(*JUNNAR)[1], NOMI_COARSE)
        self.assertEqual(reverse(*JUNNAR_SAME_CELL)[1], NOMI_COARSE)
        self.assertEqual(GOOGLE.n, 1, "the cell is remembered; no second paid call")

    def test_L08_sublocality_only_missing_part_added(self):
        NOMINATIM.reset(lambda q: (200, nomi_coarse_body("Nathusari Chopta, Sirsa, Haryana, India"), 0))
        GOOGLE.reset(g_loc("Sirsa", sub="Civil Lines"))
        self.on()
        d = json.loads(reverse(*JUNNAR)[1])
        self.assertEqual(d["display_name"], "Civil Lines, Nathusari Chopta, Sirsa, Haryana, India")

    def test_L08b_spelling_variants_are_not_added_twice(self):
        NOMINATIM.reset(lambda q: (200, nomi_coarse_body("Sulthanbathery, Wayanad, Kerala, 673592, India"), 0))
        GOOGLE.reset(g_loc("Sultan Bathery"))
        self.on()
        self.assertEqual(reverse(*JUNNAR)[1], nomi_coarse_body("Sulthanbathery, Wayanad, Kerala, 673592, India"))
        for google, osm, same in (("Sultan Bathery", "Sulthanbathery, Wayanad", True),
                                  ("Bhala Khurd", "Bhalakhurd, Ghazipur", True),
                                  ("Dingore", "Junnar, Pune, Maharashtra, India", False),
                                  ("Udayapur", "Raighar, Nabarangapur, Odisha, India", False),
                                  ("Chenthrapini", "Kodungallur, Thrissur, Kerala", False)):
            self.assertEqual(gf.already_named(google, osm), same, (google, osm))

    def test_L09_google_without_locality_keeps_osm_and_negative_cached(self):
        GOOGLE.reset(g_loc(locality=None))
        self.on()
        self.assertEqual(reverse(*JUNNAR)[1], NOMI_COARSE)
        self.assertEqual(reverse(*JUNNAR_SAME_CELL)[1], NOMI_COARSE)
        self.assertEqual(GOOGLE.n, 1)
        self.assertEqual(q1("SELECT status FROM geocode_cache")[0]["status"], "zero_results")

    def test_L10_google_country_not_india_rejected(self):
        GOOGLE.reset(g_loc(country="NP"))
        self.on()
        self.assertEqual(reverse(*JUNNAR)[1], NOMI_COARSE)

    def test_L11_osm_country_not_india_untouched(self):
        NOMINATIM.reset(lambda q: (200, nomi_coarse_body(cc="np"), 0))
        self.on()
        self.assertEqual(reverse(*JUNNAR)[1], nomi_coarse_body(cc="np"))
        self.assertEqual(GOOGLE.n, 0)

    def test_L12_flag_off_coarse_is_byte_identical(self):
        self.install(GEO_GOOGLE_SCOPE="india")         # coarse flag NOT set
        self.assertEqual(reverse(*JUNNAR)[1], NOMI_COARSE)
        self.assertEqual(GOOGLE.n, 0)

    def test_L13_full_osm_answer_never_touched(self):
        NOMINATIM.reset(nomi_ok)
        self.on()
        self.assertEqual(reverse(*JUNNAR)[1], NOMI_OK)
        self.assertEqual(GOOGLE.n, 0)

    def test_L14_india_scope_no_google_abroad_but_cache_still_served(self):
        NOMINATIM.reset(nomi_miss)
        f = self.on()
        self.assertEqual(reverse(*DUBAI)[1], NOMI_MISS)
        self.assertEqual(GOOGLE.n, 0, "scope=india: no paid call for Dubai")
        p, la, lo = f.cell(*DOHA)
        f.db.upsert(p, la, lo, {"status": "ok", "formatted_address": "Cached Doha Address", "components": [],
                                "quality": 2, "result_lat": DOHA[0], "result_lon": DOHA[1]}, 3600)
        self.assertEqual(json.loads(reverse(*DOHA)[1])["display_name"], "Cached Doha Address")
        self.assertEqual(GOOGLE.n, 0)

    def test_L15_shares_counter_daily_cap_and_coalescing(self):
        GOOGLE.reset(g_loc(delay=0.3))
        self.on(GEO_GOOGLE_DAILY_LIMIT=2)
        ts = [threading.Thread(target=reverse, args=JUNNAR) for _ in range(10)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        self.assertEqual(GOOGLE.n, 1, "10 concurrent lookups in one cell -> one call")
        for i in range(5):
            reverse(19.30 + i * 0.05, 73.95)
        self.assertEqual(GOOGLE.n, 2, "daily cap 2 holds across both kinds of lookup")
        self.assertEqual(self.used(), 2)
        self.assertEqual(reverse(19.9, 73.9)[1], NOMI_COARSE, "cap reached -> OSM answer, unchanged")

    def test_L16_status_reports_india_metrics(self):
        f = self.on()
        reverse(*JUNNAR)
        reverse(*JUNNAR_SAME_CELL)
        s = f.status()
        c = s["counters_since_start"]
        self.assertEqual((c["osm_coarse"], c["locality_added"], c["locality_google"]), (2, 2, 1))
        self.assertEqual(s["derived_since_start"]["india_coarse_enriched_ratio"], 1.0)
        self.assertEqual(s["db"]["cache_rows"]["google_locality"]["ok"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
