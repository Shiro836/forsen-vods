#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="${ENV_FILE:-$REPO_ROOT/.env}"

if [[ -z "${DATABASE_URL:-}" ]]; then
    if [[ ! -f "$ENV_FILE" ]]; then
        echo "Env file not found at $ENV_FILE (and DATABASE_URL is not set)" >&2
        exit 1
    fi
    set -a
    # shellcheck source=/dev/null
    . "$ENV_FILE"
    set +a
fi

if [[ -z "${DATABASE_URL:-}" ]]; then
    echo "DATABASE_URL is not set in $ENV_FILE" >&2
    exit 1
fi

# Strip pgxpool-only query params (pool_max_conns etc.) that pg_dump rejects.
CONN_STR="$(printf '%s' "$DATABASE_URL" | sed -E 's/([?&])pool_[a-z_]+=[^&]+&?/\1/g; s/[?&]$//')"

BACKUP_DIR="$REPO_ROOT/backups"
mkdir -p "$BACKUP_DIR"

BACKUP_FILE="$BACKUP_DIR/backup_$(date +%Y%m%d_%H%M%S).sql"
TMP_FILE="${BACKUP_FILE}.tmp"
trap 'rm -f "$TMP_FILE"' EXIT

echo "Backing up database to $BACKUP_FILE..."
pg_dump "$CONN_STR" > "$TMP_FILE"
mv "$TMP_FILE" "$BACKUP_FILE"

echo "Backup complete: $BACKUP_FILE ($(du -h "$BACKUP_FILE" | cut -f1))"
