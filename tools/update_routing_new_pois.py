"""Update baked routing matrices after POIs were appended outside meta["bbox"]
(tools/extend_poi_coverage.py) and rural buildings were cut (tools/cut_rural_outside.py).

Exact, minimal update instead of a full re-bake:
  1. Rows are restricted to the current building set (cut buildings disappear).
  2. "New" POIs = POIs of the category outside meta["bbox"] (all old ones were inside).
  3. A building's top-15 can only change if some new POI is closer by road than its
     current 15th entry. Road distance >= straight-line distance minus OSRM's snapping
     legs, so a row is re-queried when straight-line(nearest new POI) < m[-1] + SNAP_MARGIN_M,
     or when the row has < 15 entries, or the building had no row (no reachable POI).
  4. Those rows get road distances to the NEW POIs only (local OSRM), merged with
     their existing entries, and the 15 nearest are kept. All other rows are untouched.

Prerequisite: local OSRM servers on 5001/5002/5003 (tools/osrm/run_osrm.sh).
Usage: .venv/bin/python tools/update_routing_new_pois.py --cities malmo --modes walking cycling driving
"""
from __future__ import annotations
import argparse, json, time
from pathlib import Path
import numpy as np
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
import bake_routing as R

SNAP_MARGIN_M = 500.0


def lonlat_to_xy(lon, lat, lat0):
    return np.asarray(lon) * 111320 * np.cos(np.radians(lat0)), np.asarray(lat) * 110540


def update(city: str, mode: str) -> None:
    cdir = R.CITIES_ROOT / city
    s, w, n, e = json.loads((cdir / "meta.json").read_text())["bbox"]
    coords, keys = R.load_building_centroids(city)
    lat0 = float(np.mean([c[1] for c in coords]))
    bx, by = lonlat_to_xy([c[0] for c in coords], [c[1] for c in coords], lat0)
    cfg = R.MODE_OSRM[mode]
    for cat in R.POI_CATEGORIES:
        path = cdir / "routing" / mode / f"{cat}.json"
        d = json.loads(path.read_text())
        old = {k: (m, v) for k, m, v in zip(d["key"], d["m"], d["v"])}
        pois = R.load_pois(city, cat)
        new = [p for p in pois if not (s <= p[1] <= n and w <= p[0] <= e)]
        rows = []  # indices into keys needing a query
        if new:
            px, py = lonlat_to_xy([p[0] for p in new], [p[1] for p in new], lat0)
            for i, k in enumerate(keys):
                mv = old.get(k)
                lim = np.inf if (mv is None or len(mv[0]) < R.TOP_K) else mv[0][-1] + SNAP_MARGIN_M
                if lim == np.inf or np.min(np.hypot(px - bx[i], py - by[i])) < lim:
                    rows.append(i)
        t0 = time.time()
        res = R.nearest_k_by_road(cfg["url"], cfg["profile"], [coords[i] for i in rows], new) if rows else []
        upd = {keys[i]: r for i, r in zip(rows, res)}
        out_k, out_m, out_v, changed = [], [], [], 0
        for k in keys:
            m, v = old.get(k, ([], []))
            if k in upd:
                fresh = [(round(t[0]), round(t[2], 3)) for t in upd[k]]
                # idempotent re-runs: an earlier run may already have merged these same
                # new-POI distances into the row -> drop one identical old entry per fresh one
                oldl = [(mm, vv) for mm, vv in zip(m, v)]
                for f in fresh:
                    if f in oldl:
                        oldl.remove(f)
                cand = sorted(oldl + fresh, key=lambda t: t[0])[:R.TOP_K]
                nm, nv = [c[0] for c in cand], [c[1] for c in cand]
                changed += nm != list(m)
                m, v = nm, nv
            if not m:
                continue  # unreachable: frontend falls back to haversine (same as bake_routing)
            out_k.append(k); out_m.append(m); out_v.append(v)
        d.pop("i", None)   # this merge does not track POI indices: drop them (runtime then treats removals the old way)
        d.update({"key": out_k, "m": out_m, "v": out_v, "updated_at": R._now(),
                  "update_note": "rows re-queried against POIs outside meta.bbox (tools/update_routing_new_pois.py)"})
        path.write_text(json.dumps(d, separators=(",", ":")), encoding="utf-8")
        print(f"  [{city}/{mode}/{cat}] rows {len(d['key'])} (was {len(old)}), new POIs {len(new)}, "
              f"re-queried {len(rows)}, changed {changed}, {time.time()-t0:.0f}s", flush=True)
    idx = cdir / "routing" / "index.json"
    ix = json.loads(idx.read_text())
    ix["building_count"] = len(keys)
    ix.setdefault("modes", {})[mode] = {c: len(json.loads((cdir / "routing" / mode / f"{c}.json").read_text())["key"])
                                        for c in R.POI_CATEGORIES}
    ix["updated_at"] = R._now()
    idx.write_text(json.dumps(ix, indent=2), encoding="utf-8")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cities", nargs="+", required=True)
    ap.add_argument("--modes", nargs="+", default=["walking", "cycling", "driving"])
    a = ap.parse_args()
    for c in a.cities:
        for m in a.modes:
            if not R.check_osrm(m):
                raise SystemExit(f"OSRM for {m} not running")
            update(c, m)
