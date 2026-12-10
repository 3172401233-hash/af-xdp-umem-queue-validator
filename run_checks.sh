#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

echo "== compile =="
python3 -m compileall -q af_xdp_umem_validator tests run_acceptance.py

echo "== unit tests =="
python3 -m unittest discover -s tests -v

echo "== acceptance =="
python3 run_acceptance.py --strict
