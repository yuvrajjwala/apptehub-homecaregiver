#!/usr/bin/env python3
"""
geoctl - local admin for the geocoding fallback. Root-only (reads
/etc/acumen-geo/geo.env). Deliberately NOT exposed over HTTP.

  geoctl status                 full status JSON from the running service
  geoctl quota                  the Google counter row straight from Postgres
  geoctl disable [reason]       stop all Google calls now (persists across restarts)
  geoctl enable                 re-enable Google; refuses while used >= hard limit
  geoctl set-limit N            change the hard limit stored for display; the
                                service enforces GEO_GOOGLE_HARD_LIMIT - set both
  geoctl reset-counter --yes    set used back to 0 and re-arm the alert
  geoctl scrub                  scrub expired Google content now
  geoctl events [N]             last N limit/config events
"""
import json
import os
import sys
import urllib.request

ENV_FILE = "/etc/acumen-geo/geo.env"


def load_env():
    env = dict(os.environ)
    try:
        with open(ENV_FILE) as fh:
            for line in fh:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    v = v.strip()
                    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
                        v = v[1:-1]      # same quoting rule as systemd EnvironmentFile
                    env.setdefault(k.strip(), v)
    except FileNotFoundError:
        pass
    return env


def db(env):
    import psycopg2
    import psycopg2.extras
    conn = psycopg2.connect(env["GEO_DB_DSN"])
    conn.autocommit = True
    return conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)


def event(cur, kind, message, details=None):
    cur.execute("INSERT INTO geocode_events (level, kind, message, details) VALUES ('INFO', %s, %s, %s)",
                (kind, message, json.dumps(details or {})))


def main(argv):
    env = load_env()
    cmd = argv[1] if len(argv) > 1 else "status"

    if cmd == "status":
        port = env.get("GEO_LISTEN_PORT") or "8091"
        req = urllib.request.Request("http://127.0.0.1:%s/__geo/status" % port,
                                     headers={"X-Geo-Token": env.get("GEO_STATUS_TOKEN", "")})
        with urllib.request.urlopen(req, timeout=5) as r:
            print(r.read().decode())
        return 0

    conn, cur = db(env)
    hard = int(env.get("GEO_GOOGLE_HARD_LIMIT") or 1000000)

    if cmd == "quota":
        cur.execute("SELECT * FROM geocode_quota WHERE provider='google'")
        q = cur.fetchone()
        q["remaining"] = max(0, hard - q["used"])
        q["usage_pct"] = round(100.0 * q["used"] / hard, 4) if hard else 100.0
        q["enforced_hard_limit"] = hard
        print(json.dumps(q, default=str, indent=1))
    elif cmd == "disable":
        reason = argv[2] if len(argv) > 2 else "manual"
        cur.execute("""UPDATE geocode_quota SET disabled_at = now(), disabled_reason = %s, updated_at = now()
                        WHERE provider='google'""", (reason,))
        event(cur, "google_manually_disabled", "Google fallback disabled by operator", {"reason": reason})
        print("Google fallback disabled (%s). Takes effect on the next request." % reason)
    elif cmd == "enable":
        cur.execute("SELECT used FROM geocode_quota WHERE provider='google'")
        used = cur.fetchone()["used"]
        if used >= hard:
            print("Refusing: used=%d >= hard limit %d. Raise GEO_GOOGLE_HARD_LIMIT (and restart) "
                  "or run reset-counter first." % (used, hard))
            return 2
        cur.execute("""UPDATE geocode_quota SET disabled_at = NULL, disabled_reason = NULL,
                              alert_sent_at = NULL, updated_at = now() WHERE provider='google'""")
        event(cur, "google_enabled", "Google fallback re-enabled by operator", {"used": used, "hard_limit": hard})
        print("Google fallback re-enabled (used=%d of %d)." % (used, hard))
    elif cmd == "set-limit":
        n = int(argv[2])
        cur.execute("UPDATE geocode_quota SET hard_limit=%s, updated_at=now() WHERE provider='google'", (n,))
        event(cur, "google_limit_changed", "Stored hard limit changed", {"hard_limit": n})
        print("Stored hard_limit=%d. Also set GEO_GOOGLE_HARD_LIMIT=%d in %s and restart the service." % (n, n, ENV_FILE))
    elif cmd == "reset-counter":
        if "--yes" not in argv:
            print("This sets the Google counter back to 0. Re-run with --yes.")
            return 2
        cur.execute("SELECT used FROM geocode_quota WHERE provider='google'")
        before = cur.fetchone()["used"]
        cur.execute("""UPDATE geocode_quota SET used=0, day_used=0, disabled_at=NULL, disabled_reason=NULL,
                              alert_sent_at=NULL, updated_at=now() WHERE provider='google'""")
        event(cur, "google_counter_reset", "Google counter reset by operator", {"before": before})
        print("Counter reset (was %d)." % before)
    elif cmd == "scrub":
        cur.execute("""UPDATE geocode_cache SET status='expired', formatted_address=NULL, components=NULL,
                              location_type=NULL, result_types=NULL, result_lat=NULL, result_lon=NULL,
                              scrubbed_at=now()
                        WHERE provider LIKE 'google%' AND expires_at <= now() AND status <> 'expired'""")
        print("Scrubbed %d expired rows." % cur.rowcount)
    elif cmd == "events":
        n = int(argv[2]) if len(argv) > 2 else 20
        cur.execute("SELECT at, level, kind, message, details FROM geocode_events ORDER BY at DESC LIMIT %s", (n,))
        for r in cur.fetchall():
            print(json.dumps(r, default=str))
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
