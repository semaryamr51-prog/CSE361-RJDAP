#!/bin/bash
set -e
cd "$(dirname "$0")"
if ! command -v python3 >/dev/null; then
    printf 'FleetPulse requires Python 3.9 or later.\n' >&2
    exit 1
fi
exec python3 app.py --open
