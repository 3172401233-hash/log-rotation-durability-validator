#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

echo "== compileall =="
python3 -m compileall -q log_rotation_validator tests validate.py

echo "== unit tests =="
python3 -m unittest discover -s tests -v

echo "== acceptance gates =="
python3 validate.py --quick
