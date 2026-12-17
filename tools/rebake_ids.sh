#!/bin/zsh
# One command for the overnight re-bake of routing matrices with POI ids (17 Dec 2026).
# Safe after a restart: starts Docker Desktop, the three local OSRM servers (graphs already built in
# tools/osrm/data), keeps the Mac awake while it runs, and resumes tools/rebake_routing_ids.py
# (skips every matrix that already has ids). Progress: tools/osrm/rebake_ids.log
#   tools/rebake_ids.sh           start / resume in the background
#   tools/rebake_ids.sh status    how many matrices are left
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
if [ "$1" = "status" ]; then $PY tools/rebake_routing_ids.py --status; exit 0; fi
if ! docker info >/dev/null 2>&1; then
  echo "starting Docker Desktop …"; open -a Docker
  for i in $(seq 1 60); do docker info >/dev/null 2>&1 && break; sleep 3; done
fi
docker info >/dev/null 2>&1 || { echo "Docker did not start"; exit 1; }
ok=1; for p in 5001 5002 5003; do curl -s -m 5 "http://127.0.0.1:$p/table/v1/x/14.80,56.88;14.81,56.89" | grep -q '"Ok"' || ok=0; done
if [ $ok = 0 ]; then echo "starting OSRM servers …"; zsh tools/osrm/run_osrm.sh; sleep 20; fi
nohup caffeinate -is $PY tools/rebake_routing_ids.py >> tools/osrm/rebake_ids.nohup.log 2>&1 &
echo "re-bake running in the background (pid $!). Progress: tail -f tools/osrm/rebake_ids.log"
