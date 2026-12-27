#!/bin/bash
# Full run on a Linux machine with micromamba (about 32 cores, 64 GB). Tests and a small run come first, so mistakes show early.
micromamba create -y -q -p ./.venv -c conda-forge python=3.12 pip openjdk=17
export PATH="$PWD/.venv/bin:$PATH" JAVA_HOME="$PWD/.venv/lib/jvm"
pip install -q --no-cache-dir -r requirements.txt
mkdir -p out
(set -e; python -m pytest -q; python run.py --smoke; rm -rf lake_smoke; python run.py --memory 48g; rm -rf lake) > out/run.log 2>&1
echo "exit=$? finished=$(date -u +%FT%TZ)" > out/status
rm -rf .venv
