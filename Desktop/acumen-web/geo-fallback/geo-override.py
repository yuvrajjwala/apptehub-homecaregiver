#!/usr/bin/env python3
"""
geo-override — serves /reverse for geocording.gomygps.com.

Looks up the requested lat/lon in a local table of curated address points.
If the nearest curated point is within MATCH_RADIUS_M metres, its address is
returned in Nominatim's response shape. Otherwise — and on ANY error — the
request is proxied unchanged to Nominatim, so behaviour outside the curated
area is exactly what it was before this service existed.

When GEO_FALLBACK_ENABLED is on, a point Nominatim cannot answer gets a second
chance via geofallback.py (Redis -> Postgres -> Google). If that also has
nothing, the original Nominatim response is returned unchanged. With
GEO_OSM_COARSE_FALLBACK on, an Indian answer that names only the
tehsil/district gets the village name added in front (same chain).

Data: /opt/geo-override/overrides.json  [{lat, lon, address}, ...]
"""
import json, math, os, sys, urllib.request, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.path.dirname(os.path.abspath(__file__))
DATA = os.environ.get("GEO_OVERRIDES_PATH") or os.path.join(BASE, "overrides.json")
NOMINATIM = os.environ.get("GEO_NOMINATIM_URL") or "http://127.0.0.1:8080"
MATCH_RADIUS_M = 50.0
LISTEN = (os.environ.get("GEO_LISTEN_HOST") or "127.0.0.1", int(os.environ.get("GEO_LISTEN_PORT") or 8091))

with open(DATA) as fh:
    POINTS = json.load(fh)

# Bucket points into ~0.01° cells so lookup touches only nearby candidates.
CELL = 0.0005   # ~56m; must be >= MATCH_RADIUS_M so the 3x3 scan covers the radius
GRID = {}
for p in POINTS:
    GRID.setdefault((int(p["lat"] / CELL), int(p["lon"] / CELL)), []).append(p)

R = 6371000.0

# Optional second-chance lookup. Any problem importing or starting it leaves
# FALLBACK = None, and the service then behaves exactly as it did before.
FALLBACK = None
try:
    import geofallback
    FALLBACK = geofallback.from_env()
except Exception as e:
    sys.stderr.write(json.dumps({"level": "ERROR", "svc": "geo-override", "event": "fallback_disabled",
                                 "error": type(e).__name__, "detail": str(e)[:200]}) + "\n")
    FALLBACK = None

def haversine(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))

def nearest(lat, lon):
    ci, cj = int(lat / CELL), int(lon / CELL)
    best, best_d = None, None
    for i in (ci - 1, ci, ci + 1):
        for j in (cj - 1, cj, cj + 1):
            for p in GRID.get((i, j), ()):
                d = haversine(lat, lon, p["lat"], p["lon"])
                if best_d is None or d < best_d:
                    best, best_d = p, d
    return (best, best_d) if best is not None and best_d <= MATCH_RADIUS_M else (None, None)

def proxy(path):
    with urllib.request.urlopen(NOMINATIM + path, timeout=20) as r:
        return r.status, r.read(), r.headers.get("Content-Type", "application/json")

def reverse_with_fallback(path, lat, lon):
    """Nominatim first, exactly as before. Only when it has no usable address
    is the fallback asked; if the fallback has nothing either, Nominatim's own
    response (or exception) is passed through untouched."""
    try:
        code, body, ctype = proxy(path)
    except Exception:
        if FALLBACK is None:
            raise
        FALLBACK.metrics.inc("osm_errors")
        resp = FALLBACK.resolve(lat, lon, osm_failed=True)
        if resp is None:
            raise                       # caller's existing error handling, unchanged
        return 200, json.dumps(resp).encode(), "application/json"
    if FALLBACK is None:
        return code, body, ctype
    kind = geofallback.classify_osm(code, body)
    if kind == "coarse":
        if not FALLBACK.cfg.osm_coarse_fallback:
            FALLBACK.metrics.inc("osm_hits")            # flag off: same as before
            return code, body, ctype
        # India, tehsil/district only: try to add the village name, else keep OSM's answer
        FALLBACK.metrics.inc("osm_coarse")
        enriched = FALLBACK.enrich(lat, lon, body)
        return (200, enriched, "application/json") if enriched else (code, body, ctype)
    if kind == "ok":
        FALLBACK.metrics.inc("osm_hits")
        return code, body, ctype
    FALLBACK.metrics.inc("osm_misses" if kind == "miss" else "osm_errors")
    resp = FALLBACK.resolve(lat, lon, osm_failed=(kind == "error"))
    if resp is None:
        return code, body, ctype
    return 200, json.dumps(resp).encode(), "application/json"

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        if isinstance(body, str):
            body = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _status(self, parsed):
        # Internal only: nginx forwards just /reverse* to this port, and the
        # token is required on top of the loopback check.
        token = self.headers.get("X-Geo-Token") or urllib.parse.parse_qs(parsed.query).get("token", [""])[0]
        if self.client_address[0] not in ("127.0.0.1", "::1") or not FALLBACK.check_token(token):
            return self._send(404, json.dumps({"error": "not found"}))
        return self._send(200, json.dumps(FALLBACK.status(), default=str, indent=1))

    def do_GET(self):
        try:
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path == "/__geo/status" and FALLBACK is not None:
                return self._status(parsed)
            if not parsed.path.rstrip("/").endswith("/reverse"):
                code, body, ctype = proxy(self.path)
                return self._send(code, body, ctype)

            q = urllib.parse.parse_qs(parsed.query)
            lat = float(q.get("lat", [""])[0])
            lon = float(q.get("lon", [""])[0])

            hit, dist = nearest(lat, lon)
            if hit is None:
                code, body, ctype = reverse_with_fallback(self.path, lat, lon)   # outside curated area
                return self._send(code, body, ctype)

            if FALLBACK is not None:
                FALLBACK.metrics.inc("curated_hits")

            # Keep Nominatim's structured fields, swap in the curated address text.
            try:
                _, raw, _ = proxy(self.path)
                base = json.loads(raw)
                if not isinstance(base, dict):
                    base = {}
            except Exception:
                base = {}

            base.update({
                "display_name": hit["address"],
                "lat": "%.7f" % hit["lat"],
                "lon": "%.7f" % hit["lon"],
                "source": "acumen-override",
                "match_distance_m": round(dist, 1),
            })
            base.setdefault("licence", "Curated address data")
            self._send(200, json.dumps(base))
        except Exception:
            try:
                code, body, ctype = proxy(self.path)          # never fail closed
                self._send(code, body, ctype)
            except Exception:
                self._send(502, json.dumps({"error": "upstream unavailable"}))

if __name__ == "__main__":
    ThreadingHTTPServer(LISTEN, Handler).serve_forever()
