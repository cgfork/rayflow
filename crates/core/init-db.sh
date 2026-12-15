#!/usr/bin/env bash
set -euo pipefail

if (($#)); then
    if (($# == 1)) && [[ "$1" == '-h' || "$1" == '--help' ]]; then
        cat <<'EOF'
Usage: ./init-db.sh

Apply pending Toasty migrations for Rayflow core.
Set DATABASE_URL to a mysql:// URL or an existing postgres:// or postgresql:// database.
Use a separate database from the Rayflow server.
EOF
        exit 0
    fi
    printf 'Usage: ./init-db.sh [--help]\n' >&2
    exit 1
fi

case "${DATABASE_URL:-}" in
    mysql://*) backend=mysql ;;
    postgres://*|postgresql://*) backend=pg ;;
    *)
        printf 'Set DATABASE_URL to a mysql://, postgres:// or postgresql:// URL for core.\n' >&2
        exit 1
        ;;
esac

core_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$core_dir"
exec cargo run -p core --no-default-features --features "$backend" --bin core-init-db
