"""Resumable re-bake of ALL routing matrices with POI ids ("i"), so what-if removals stay on the network.

Only files that still lack "i" are re-baked, one (city, mode, category) at a time, so the job can be stopped,
the computer restarted, and the same command continues where it left off. Needs the local OSRM servers
(tools/rebake_ids.sh starts Docker + OSRM, keeps the Mac awake and runs this script).

usage: .venv/bin/python tools/rebake_routing_ids.py [--cities ...] [--modes ...] [--status]
log:   tools/osrm/rebake_ids.log"""
from __future__ import annotations
import argparse, json, subprocess, sys, time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools'))
import bake_routing as R  # noqa: E402

LOG = ROOT / 'tools' / 'osrm' / 'rebake_ids.log'
# smallest cities first so useful results land early
CITY_ORDER = ['kalmar', 'vaxjo', 'norrkoping', 'uppsala', 'malmo', 'goteborg', 'stockholm']


def log(msg):
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    print(line, flush=True)
    with open(LOG, 'a', encoding='utf-8') as f: f.write(line + '\n')


def has_ids(path: Path) -> bool:
    if not path.exists(): return False
    try:
        with open(path, encoding='utf-8') as f: head = f.read(400)
        if '"i"' in head: return True          # cheap check first (key order: mode, cat, n, baked_at, key, m, v, i)
        d = json.loads(path.read_text(encoding='utf-8'))
        return bool(d.get('i')) or not d.get('key')   # an empty matrix (no POIs) needs no ids
    except Exception:
        return False


def todo(cities, modes):
    out = []
    for c in cities:
        for m in modes:
            for cat in R.POI_CATEGORIES:
                if not (R.CITIES_ROOT / c / 'pois' / f'{cat}.geojson').exists(): continue
                if not has_ids(R.CITIES_ROOT / c / 'routing' / m / f'{cat}.json'): out.append((c, m, cat))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--cities', nargs='+', default=CITY_ORDER)
    ap.add_argument('--modes', nargs='+', default=['walking', 'cycling', 'driving'])
    ap.add_argument('--status', action='store_true', help='only report what is left')
    a = ap.parse_args()
    left = todo(a.cities, a.modes)
    total = sum(1 for c in a.cities for m in a.modes for cat in R.POI_CATEGORIES if (R.CITIES_ROOT / c / 'pois' / f'{cat}.geojson').exists())
    log(f"status: {total - len(left)}/{total} matrices have POI ids; {len(left)} to go")
    if a.status or not left: return 0
    for m in a.modes:
        if not R.check_osrm(m):
            log(f"OSRM '{m}' not reachable — start it with tools/rebake_ids.sh (Docker + tools/osrm/run_osrm.sh). Stopping.")
            return 1
    for i, (c, m, cat) in enumerate(left, 1):
        t0 = time.time(); log(f"[{i}/{len(left)}] {c} {m} {cat} …")
        r = subprocess.run([sys.executable, str(ROOT / 'tools' / 'bake_routing.py'), '--cities', c, '--modes', m, '--cats', cat, '--force'],
                           cwd=ROOT, capture_output=True, text=True)
        ok = r.returncode == 0 and has_ids(R.CITIES_ROOT / c / 'routing' / m / f'{cat}.json')
        log(f"[{i}/{len(left)}] {c} {m} {cat} {'done' if ok else 'FAILED'} in {time.time() - t0:.0f}s"
            + ('' if ok else f"\n{(r.stderr or r.stdout)[-1500:]}"))
        if not ok and not R.check_osrm(m):
            log('OSRM went away — stopping (re-run to resume).'); return 1
    left = todo(a.cities, a.modes)
    log(f"finished: {len(left)} matrices still without ids" + (f" {left}" if left else ' — all done'))
    return 0


if __name__ == '__main__':
    sys.exit(main())
