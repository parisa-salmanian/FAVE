"""Geometry helpers shared by the robustness bake (tools/bake_robustness.py) and the
runtime what-if rescoring.  Local data only."""
import json
from functools import lru_cache
from pathlib import Path
import numpy as np
from scipy.spatial import cKDTree

WALK_KMH, MAX_ACCESS_M, K_STOPS = 5.0, 1500.0, 3
DETOUR_DEFAULT, DETOUR_SAMPLE = 1.3, 6000          # lib/routingMatrix.js


def xy(lonlat, lat0):
    """Equirectangular metres (good to <0.5 % inside one city)."""
    a = np.asarray(lonlat, float).reshape(-1, 2)
    return np.c_[a[:, 0] * 111320 * np.cos(np.deg2rad(lat0)), a[:, 1] * 110540]


def poi_points(city_dir, cat):
    f = Path(city_dir) / 'pois' / f'{cat}.geojson'
    if not f.exists():
        return np.zeros((0, 2))
    pts = []
    for ft in json.load(open(f))['features']:
        g = ft.get('geometry') or {}
        c = g.get('coordinates')
        if not c:
            continue
        if g['type'] == 'Point':
            pts.append(c[:2])
        else:                                   # polygon-ish: mean of the first ring
            ring = np.array(c[0] if g['type'] == 'Polygon' else c[0][0], float)
            pts.append(ring[:, :2].mean(0).tolist())
    return np.array(pts, float).reshape(-1, 2)


def detour_factor(row_ll, d0, poi_ll, lat0):
    """routingDetourFactor: mean nearest NETWORK metres / mean nearest STRAIGHT-LINE metres
    over evenly sampled matrix rows, pairs < 25 m excluded, clamp [1, 2.5]."""
    if not len(poi_ll) or not len(row_ll):
        return DETOUR_DEFAULT
    n = len(row_ll); step = max(1, n // DETOUR_SAMPLE)
    rows = np.arange(0, n, step)
    crow, _ = cKDTree(xy(poi_ll, lat0)).query(xy(row_ll[rows], lat0))
    net = d0[rows]
    ok = np.isfinite(net) & (net > 0) & (crow >= 25)
    if ok.sum() < 20 or crow[ok].sum() <= 0:
        return DETOUR_DEFAULT
    return float(np.clip(net[ok].sum() / crow[ok].sum(), 1.0, 2.5))


@lru_cache(maxsize=8)
def _network(path):
    net = json.load(open(path))
    stops = np.array(net['stops'], float)
    wait = np.array(net['wait_min'], float)
    Tm = np.array([[np.inf if v is None else v for v in row] for row in net['time_min']], float)
    return stops, wait, Tm


def transit_minutes(net, bxy, poi_ll, lat0, k=3):
    """Nearest-k public-transport minutes from each building to the category's POIs on the
    baked stop network (lib/transit.js): access walk to one of the 3 nearest stops (<=1500 m)
    + boarding wait + in-vehicle + egress walk.  The k POIs nearest by straight line are
    scored.  `net` = parsed network.json or a path to it.  NaN = no usable stop path."""
    if isinstance(net, (str, Path)):
        stops, wait, Tm = _network(str(net))
    else:
        stops = np.array(net['stops'], float); wait = np.array(net['wait_min'], float)
        Tm = np.array([[np.inf if v is None else v for v in row] for row in net['time_min']], float)
    B = len(bxy)
    out = np.full((B, k), np.nan, np.float32)
    if not len(poi_ll):
        return out
    sxy = xy(stops, lat0); stree = cKDTree(sxy)
    sd, si = stree.query(bxy, k=K_STOPS)
    acc = np.where(sd <= MAX_ACCESS_M, sd / 1000 / WALK_KMH * 60, np.inf)
    pxy = xy(poi_ll, lat0); kk = min(k, len(pxy))
    pd_, pi_ = cKDTree(pxy).query(bxy, k=kk)
    pi_ = np.asarray(pi_).reshape(B, kk)
    ed, ei = stree.query(pxy, k=K_STOPS)
    ed = np.asarray(ed).reshape(len(pxy), K_STOPS); ei = np.asarray(ei).reshape(len(pxy), K_STOPS)
    egr = np.where(ed <= MAX_ACCESS_M, ed / 1000 / WALK_KMH * 60, np.inf)
    SC = np.full((len(pxy), len(stops)), np.inf)          # wait[s] + ride s->POI stop + egress
    for j in range(K_STOPS):
        SC = np.minimum(SC, Tm[:, ei[:, j]].T + egr[:, j][:, None])
    SC += wait[None, :]
    for c in range(kk):
        tot = np.full(B, np.inf)
        for s in range(K_STOPS):
            tot = np.minimum(tot, acc[:, s] + SC[pi_[:, c], si[:, s]])
        out[:, c] = np.where(np.isfinite(tot), tot, np.nan)
    return out
