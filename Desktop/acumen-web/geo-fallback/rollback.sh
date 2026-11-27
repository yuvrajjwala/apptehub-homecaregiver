#!/bin/bash
# rollback.sh [backup_dir] - restore geo-override exactly as it was before
# the fallback deploy. Defaults to the most recent backup.
#
# Faster, code-free alternative: set GEO_FALLBACK_ENABLED=0 in
# /etc/acumen-geo/geo.env and `systemctl restart geo-override` - the service
# then behaves byte-for-byte as before (verified by replay).
#
# Never touches the geocoding database, Redis, or the Google counter.
set -euo pipefail
DST=/opt/geo-override
BK=${1:-$(cat "$DST/.last_backup")}
test -f "$BK/geo-override.py" || { echo "no backup at $BK"; exit 1; }

echo "restoring from $BK"
cp -p "$BK/geo-override.py" "$DST/geo-override.py.rb"
mv "$DST/geo-override.py.rb" "$DST/geo-override.py"
if [ -f "$BK/geofallback.py" ]; then cp -p "$BK/geofallback.py" "$DST/geofallback.py"; else rm -f "$DST/geofallback.py"; fi
if [ -f "$BK/fallback.conf" ]; then
    cp -p "$BK/fallback.conf" /etc/systemd/system/geo-override.service.d/fallback.conf
else
    rm -f /etc/systemd/system/geo-override.service.d/fallback.conf
    rmdir /etc/systemd/system/geo-override.service.d 2>/dev/null || true
fi
systemctl daemon-reload
systemctl restart geo-override
for _ in $(seq 1 30); do
    curl -s --max-time 5 'http://127.0.0.1:8091/reverse?format=json&lat=28.5355&lon=77.391&zoom=18&addressdetails=1' \
        | grep -q '"display_name"' && { echo "rolled back - geo-override healthy"; exit 0; }
    sleep 1
done
echo "WARNING: service not answering after rollback - check: journalctl -u geo-override -n 50"
exit 1
