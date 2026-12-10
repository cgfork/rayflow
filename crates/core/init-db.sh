#!/usr/bin/env bash
set -euo pipefail

if (($#)); then
    if (($# == 1)) && [[ "$1" == '-h' || "$1" == '--help' ]]; then
        cat <<'EOF'
Usage: ./init-db.sh

Create a MySQL database for Rayflow core and apply pending Toasty migrations.
Set DATABASE_URL to a mysql:// URL with a database name for core.
Use a separate database from the Rayflow server.
EOF
        exit 0
    fi
    printf 'Usage: ./init-db.sh [--help]\n' >&2
    exit 1
fi

if [[ -z "${DATABASE_URL:-}" ]]; then
    printf 'Set DATABASE_URL to a mysql:// URL with a database name for core.\n' >&2
    exit 1
fi

core_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$core_dir"
exec cargo run -p core --bin core-init-db
