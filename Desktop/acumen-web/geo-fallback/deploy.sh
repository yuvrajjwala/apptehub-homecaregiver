#!/bin/bash
# deploy.sh - install the geocoding fallback into the live geo-override service.
#
# Flags are NOT changed here: the service comes up with whatever is set in
# /etc/acumen-geo/geo.env (all OFF by default = behaviour identical to today).
# Change stages by editing geo.env and running: systemctl restart geo-override
#
# Backs up everything it replaces, restarts once, health-checks, and rolls
# itself back automatically if the health check fails.
set -euo pipefail

SRC=/opt/geo-override-next
DST=/opt/geo-override
DROPIN_DIR=/etc/systemd/system/geo-override.service.d
DROPIN=$DROPIN_DIR/fallback.conf
BK=$DST/backup-$(date +%Y%m%d%H%M%S)
Q_INDIA='/reverse?format=json&lat=28.535500&lon=77.391000&zoom=18&addressdetails=1'
Q_CURATED='/reverse?format=json&lat=28.602788888888888&lon=77.44799&zoom=18&addressdetails=1'

health() {
    local body
    for _ in $(seq 1 30); do
        if body=$(curl -s --max-time 5 "http://127.0.0.1:8091$Q_INDIA") \
           && echo "$body" | python3 -c 'import sys,json; d=json.load(sys.stdin); assert d["display_name"] and isinstance(d["address"],dict)' 2>/dev/null \
           && curl -s --max-time 5 "http://127.0.0.1:8091$Q_CURATED" | grep -q '"source": "acumen-override"'; then
            return 0
        fi
        sleep 1
    done
    return 1
}

echo "[1/5] pre-flight"
python3 -m py_compile "$SRC/geo-override.py" "$SRC/geofallback.py" "$SRC/geoctl.py"
python3 -c "import redis, psycopg2"
test -r /etc/acumen-geo/geo.env
health || { echo "live service is not healthy BEFORE deploy - aborting, nothing changed"; exit 1; }

echo "[2/5] backup -> $BK"
mkdir -p "$BK"
cp -p "$DST/geo-override.py" "$BK/"
[ -f "$DST/geofallback.py" ] && cp -p "$DST/geofallback.py" "$BK/" || true
[ -f "$DROPIN" ] && cp -p "$DROPIN" "$BK/fallback.conf" || true
echo "$BK" > "$DST/.last_backup"

echo "[3/5] install"
install -m 755 "$SRC/geofallback.py" "$DST/geofallback.py"
install -m 755 "$SRC/geoctl.py" "$DST/geoctl.py"
install -m 755 "$SRC/rollback.sh" "$DST/rollback.sh"
install -m 755 "$SRC/geo-override.py" "$DST/geo-override.py.new"
mv "$DST/geo-override.py.new" "$DST/geo-override.py"          # atomic replace
mkdir -p "$DROPIN_DIR"
cat > "$DROPIN" <<'CONF'
# Added by geo-fallback deploy. Feature flags live in the env file.
[Service]
EnvironmentFile=-/etc/acumen-geo/geo.env
CONF
systemctl daemon-reload

echo "[4/5] restart"
systemctl restart geo-override

echo "[5/5] health check"
if health; then
    echo "OK - geo-override healthy. Flags:"
    grep -E '^GEO_(FALLBACK|GOOGLE)_ENABLED=' /etc/acumen-geo/geo.env
    echo "Rollback any time:  $DST/rollback.sh"
else
    echo "HEALTH CHECK FAILED - rolling back"
    "$SRC/rollback.sh" "$BK"
    exit 1
fi
