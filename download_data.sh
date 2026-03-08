#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# download_data.sh
# Downloads NYC TLC Yellow Taxi Parquet files for every month of 2025.
# Files are placed in  ../data/  relative to this script (i.e. project root).
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

YEAR=2025
BASE_URL="https://d37ci6vzurychx.cloudfront.net/trip-data"
DEST_DIR="$(cd "$(dirname "$0")/.." && pwd)/data"

mkdir -p "$DEST_DIR"

echo "Downloading NYC TLC Yellow Taxi data for $YEAR → $DEST_DIR"
echo

for MONTH in $(seq -w 1 12); do
    FILE="yellow_tripdata_${YEAR}-${MONTH}.parquet"
    URL="${BASE_URL}/${FILE}"
    OUT="${DEST_DIR}/${FILE}"

    if [[ -f "$OUT" ]]; then
        echo "  ✔  $FILE  (already exists, skipping)"
        continue
    fi

    echo "  ↓  Downloading $FILE …"
    curl -fL --progress-bar -o "$OUT" "$URL" || {
        echo "  ✗  Failed to download $FILE (it may not be published yet)."
    }
done

echo
echo "Done. Files in $DEST_DIR:"
ls -lh "$DEST_DIR"/*.parquet 2>/dev/null || echo "  (none found)"
