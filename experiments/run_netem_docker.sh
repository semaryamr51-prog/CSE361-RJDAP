#!/usr/bin/env bash
set -euo pipefail

# Run only after approving NET_ADMIN/NET_RAW inside this isolated container.
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
EVIDENCE_DIR="${1:-$PROJECT_DIR/results/phase2/netem-$(date -u +%Y%m%dT%H%M%SZ)}"
if [[ $# -gt 0 ]]; then shift; fi
mkdir -p "$EVIDENCE_DIR"
EVIDENCE_DIR="$(cd "$EVIDENCE_DIR" && pwd)"
if [[ -n "$(ls -A "$EVIDENCE_DIR")" ]]; then
    echo "Choose an empty output directory to preserve previous evidence." >&2
    exit 2
fi

docker build -f "$PROJECT_DIR/experiments/Dockerfile.netem" \
    -t fleetpulse-netem:phase2 "$PROJECT_DIR"
docker image inspect fleetpulse-netem:phase2 > "$EVIDENCE_DIR/docker-image.json"
python3 - "$PROJECT_DIR" "$EVIDENCE_DIR" <<'PY'
import json
import pathlib
import subprocess
import sys

project, output = map(pathlib.Path, sys.argv[1:])
config = json.loads((project / 'config/scheduler_config.json').read_text())
config['max_outstanding'] = 16
(output / 'scheduler_config.json').write_text(json.dumps(config, indent=2) + '\n')
repository = {}
for name, args in [('branch', ['rev-parse', '--abbrev-ref', 'HEAD']),
                   ('sha', ['rev-parse', 'HEAD']),
                   ('remote', ['remote', 'get-url', 'origin']),
                   ('dirty_status', ['status', '--porcelain=v1'])]:
    repository[name] = subprocess.check_output(['git', *args], cwd=project, text=True).strip()
(output / 'repository.json').write_text(json.dumps(repository, indent=2) + '\n')
(output / 'Dockerfile.netem').write_bytes((project / 'experiments/Dockerfile.netem').read_bytes())
PY

# --network none provides only this container's loopback; no host interface is used.
docker run --rm --init --network none \
    --cap-drop ALL --cap-add NET_ADMIN --cap-add NET_RAW \
    --security-opt no-new-privileges \
    -e FLEETPULSE_ISOLATED_NETEM=1 -e PYTHONDONTWRITEBYTECODE=1 \
    -e FLEETPULSE_REPO_INFO_FILE=/evidence/repository.json \
    --mount "type=bind,source=$PROJECT_DIR,target=/work,readonly" \
    --mount "type=bind,source=$EVIDENCE_DIR,target=/evidence" \
    fleetpulse-netem:phase2 \
    python3 -m experiments.phase2_recovery \
    --impairment-mode netem --interface lo --dumpcap /usr/bin/dumpcap \
    --config /evidence/scheduler_config.json --workers 4 --tasks 1000 --runs 5 \
    --out /evidence "$@" 2>&1 | tee "$EVIDENCE_DIR/campaign.log"
