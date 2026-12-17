"""Bake the inputs of the Reason Grid / verdict multiverse (robustness view).

Per city, for every residential building with synthetic residents (synthpop pop > 0):
  D[mode, cat, b, 0..2]  nearest-3 NETWORK metres (baked routing matrices), walk/cycle/drive
  T[cat, b, 0..2]        nearest-3 public-transport minutes on the baked stop network,
                         mirroring lib/transit.js (access walk <=1500 m to one of the 3 nearest
                         stops + boarding wait + in-vehicle + egress walk); NaN = no stop path
  pop, inc, nz, deso, ll building residents, income, needZ, DeSO code, [lon, lat]
  detour[mode, cat]      network / straight-line ratio of the category (routingDetourFactor rule)

Output: frontend/assets/data/cities/<key>/robustness/inputs.npz.  Offline, repo data only
(no external APIs).  Port of FAVE_multiverse/extract.py + extract_transit.py.

    python tools/bake_robustness.py              # all 7 cities
    python tools/bake_robustness.py vaxjo malmo
"""
import json, sys
from pathlib import Path
import numpy as np
from scipy.spatial import cKDTree

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'frontend/assets/data/cities'
sys.path.insert(0, str(ROOT))
from api.robustness.geo import xy, poi_points, transit_minutes, detour_factor   # noqa: E402

CITIES = ['vaxjo', 'malmo', 'goteborg', 'stockholm', 'kalmar', 'norrkoping', 'uppsala']
NET_MODES = ['walking', 'cycling', 'driving']
CATS = ['grocery', 'pharmacy', 'healthcare_center', 'school_primary', 'kindergarten',
        'dentistry', 'school_high', 'hospital', 'veterinary', 'university']
SNAP_M = 45.0


def bake(city):
    sp = json.load(open(DATA / city / 'synthpop/buildings.json'))
    pop = np.array(sp['pop'], float); keep = pop > 0
    keys = [k for k, ok in zip(sp['k'], keep) if ok]
    ll = np.array([[float(t) for t in k.split(',')] for k in keys])
    lat0 = float(ll[:, 1].mean()); bxy = xy(ll, lat0); B = len(keys)
    D = np.full((len(NET_MODES), len(CATS), B, 3), np.nan, np.float32)
    detour = np.full((len(NET_MODES), len(CATS)), np.nan)
    cover = {}
    for mi, mode in enumerate(NET_MODES):
        for ci, cat in enumerate(CATS):
            f = DATA / city / 'routing' / mode / f'{cat}.json'
            if not f.exists():
                continue
            d = json.load(open(f))
            rll = np.array([[float(t) for t in k.split(',')] for k in d['key']])
            idx = {k: i for i, k in enumerate(d['key'])}
            rows = np.array([idx.get(k, -1) for k in keys])
            miss = rows < 0
            if miss.any():
                dist, nn = cKDTree(xy(rll, lat0)).query(bxy[miss])
                rows[np.where(miss)[0]] = np.where(dist <= SNAP_M, nn, -1)
            m = d['m']
            for b, r in enumerate(rows):
                if r >= 0 and m[r]:
                    v = m[r][:3]
                    D[mi, ci, b, :len(v)] = v
            cover[f'{mode}/{cat}'] = float((rows >= 0).mean())
            d0 = np.array([row[0] if row else np.nan for row in m], float)
            detour[mi, ci] = detour_factor(rll, d0, poi_points(DATA / city, cat), lat0)
    # public transport on the baked stop network
    net = json.load(open(DATA / city / 'transit/network.json'))
    T = np.full((len(CATS), B, 3), np.nan, np.float32)
    for ci, cat in enumerate(CATS):
        P = poi_points(DATA / city, cat)
        if len(P):
            T[ci] = transit_minutes(net, bxy, P, lat0)
    out = DATA / city / 'robustness'; out.mkdir(exist_ok=True)
    np.savez_compressed(out / 'inputs.npz', D=D, T=T, pop=pop[keep],
                        inc=np.array(sp['inc'], float)[keep], nz=np.array(sp['nz'], float)[keep],
                        deso=np.array(sp['de'])[keep], ll=ll, detour=detour,
                        modes=np.array(NET_MODES), cats=np.array(CATS))
    print(city, B, 'buildings | min routing coverage', round(min(cover.values()), 3),
          '| detour walk', np.round(detour[0], 2).tolist(), flush=True)


if __name__ == '__main__':
    for c in (sys.argv[1:] or CITIES):
        bake(c)
