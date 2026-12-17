"""Verdict multiverse: every reasonable version (specification) of FAVE's accessibility
fairness model, evaluated on baked network distances (tools/bake_robustness.py).

All decisions, options and verdict rules come from config.json.  Port of
FAVE_multiverse/multiverse.py, extended with:
  - unit 'district' (each DeSO counts once in the city indices),
  - the absolute 'beyond target' verdict,
  - what-if scenarios (added / removed POIs) for the 'reduces inequality' verdict.
"""
import hashlib, itertools, json, threading, time
from functools import lru_cache
from pathlib import Path
import numpy as np
from scipy.spatial import cKDTree

from .geo import xy, poi_points, transit_minutes

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DATA = ROOT / 'frontend/assets/data/cities'
CFG = json.load(open(HERE / 'config.json', encoding='utf-8'))

CATS = CFG['categories']
DEC = {d: [str(o) for o in opts] for d, opts in CFG['decisions'].items()}
DECS = list(DEC)
SPECS = [dict(zip(DECS, combo)) for combo in itertools.product(*DEC.values())]
N = len(SPECS)
SPEC_INDEX = {tuple(s[d] for d in DECS): i for i, s in enumerate(SPECS)}
OPT_IDX = np.array([[DEC[d].index(s[d]) for d in DECS] for s in SPECS])
FAVE_DEFAULT = {d: str(v) for d, v in CFG['fave_default'].items()}
INDICES = CFG['indices']
MODES = DEC['mode']
NET_MODES = ['walking', 'cycling', 'driving']
BUNDLES = {k: (CATS if v == '*' else v) for k, v in CFG['bundles'].items()}
SPEED, FACTOR = CFG['speed_kmh'], CFG['mode_factor']
KAPPA, PRIO, TARGET = CFG['kappa'], CFG['priority'], CFG['target_min']
UNREACH = float(CFG['unreach_ratio'])
GRAV_S = sorted({float(m.split('_k')[1]) for m in DEC['measure'] if m.startswith('gravity_k')})


# ---------------- weighted inequality indices ----------------
def wgini(x, w):
    o = np.argsort(x); x, w = x[o], w[o]
    cw = np.cumsum(w); cxw = np.cumsum(x * w)
    if cxw[-1] <= 0: return np.nan
    L = np.r_[0, cxw / cxw[-1]]; F = np.r_[0, cw / cw[-1]]
    return 1 - np.sum((F[1:] - F[:-1]) * (L[1:] + L[:-1]))

def wge2(x, w):
    mu = np.average(x, weights=w)
    return 0.5 * (np.average((x / mu) ** 2, weights=w) - 1) if mu > 0 else np.nan

def watk(x, w, e=0.5):
    mu = np.average(x, weights=w)
    return 1 - np.average(x ** (1 - e), weights=w) ** (1 / (1 - e)) / mu if mu > 0 else np.nan

def wconc(g, w, inc):
    """Concentration index of goodness g by income rank (> 0: access favours richer)."""
    o = np.argsort(inc, kind='stable'); g, w = g[o], w[o]
    cw = np.cumsum(w); r = (cw - w / 2) / cw[-1]
    mu = np.average(g, weights=w)
    return 2 * np.average((g - mu) * (r - np.average(r, weights=w)), weights=w) / mu

def indices(q, g, w, inc):
    qq = q + 1e-9
    v = dict(gini=wgini(qq, w), ge2=wge2(qq, w), conc_index=wconc(g + 1e-9, w, inc))
    v['atkinson0.5'] = watk(qq, w)
    return [v[k] for k in INDICES]


# ---------------- inputs ----------------
def fave_population(city, deso):
    """Buildings FAVE counts: urban DeSOs (code letter C) outside the districts FAVE drops."""
    P = CFG.get('population', {})
    keep = np.ones(len(deso), bool)
    if P.get('urban_only'):
        keep &= np.array([len(d) > 4 and d[4] == 'C' for d in deso])
    excl = {n.lower() for n in P.get('exclude_districts', [])}
    if excl:
        names = {}
        for f in (ROOT / 'frontend/assets/data').glob('*_regso.geojson'):
            if f.name.lower().startswith(city.lower()[:4]):
                for ft in json.load(open(f, encoding='utf-8'))['features']:
                    pr = ft['properties']; names[pr.get('regsokod')] = str(pr.get('regsonamn', '')).lower()
        dg = DATA / city / 'demographics/deso.geojson'
        reg = {ft['properties']['deso']: ft['properties'].get('regso')
               for ft in json.load(open(dg, encoding='utf-8'))['features']} if dg.exists() else {}
        bad = {d for d, r in reg.items() if names.get(r, '') in excl}
        keep &= np.array([d not in bad for d in deso])
    return keep


@lru_cache(maxsize=8)
def inputs(city):
    f = DATA / city / 'robustness' / 'inputs.npz'
    if not f.exists():
        raise FileNotFoundError(f'{f} missing: run  python tools/bake_robustness.py {city}')
    z = np.load(f, allow_pickle=False)
    I = {k: z[k] for k in z.files}
    keep = fave_population(city, I['deso'])
    for k in ('D', 'T'):
        I[k] = I[k][..., keep, :]
    for k in ('pop', 'inc', 'nz', 'deso', 'll'):
        I[k] = I[k][keep]
    I['lat0'] = float(I['ll'][:, 1].mean()); I['bxy'] = xy(I['ll'], I['lat0'])
    pop = I['pop']
    ud, dinv = np.unique(I['deso'], return_inverse=True)
    dpop = np.bincount(dinv, pop)
    I.update(ud=ud, dinv=dinv, dpop=dpop,
             dnz=np.bincount(dinv, pop * I['nz']) / np.maximum(dpop, 1e-9),
             dinc=np.bincount(dinv, pop * I['inc']) / np.maximum(dpop, 1e-9))
    I['keepD'] = np.bincount(dinv) >= CFG['min_buildings_per_deso']
    return I


def travel_arrays(I, D, T):
    """ratio[mode, cat, B] = nearest time / target (capped), grav[mode, s, cat, B]."""
    B = D.shape[2]
    ratio = np.empty((len(MODES), len(CATS), B), np.float32)
    grav = np.empty((len(MODES), len(GRAV_S), len(CATS), B), np.float32)
    for mi, m in enumerate(MODES):
        for ci, c in enumerate(CATS):
            if m == 'transit':
                # a trip is the faster of the stop-network trip and walking the network
                walk = np.sort(D[0, ci].astype(float), axis=1) / 1000 / SPEED['walking'] * 60
                tp = np.where(np.isnan(T[ci]), np.inf, T[ci].astype(float))
                both = np.sort(np.concatenate([np.nan_to_num(walk, nan=np.inf), tp], 1), 1)[:, :3]
                both[~np.isfinite(both)] = np.nan
                t = both[:, 0]
                eff = both / 60 * SPEED['walking']          # walking-equivalent km
            else:
                d = np.sort(D[NET_MODES.index(m), ci].astype(float), axis=1)
                t = d[:, 0] / 1000 / SPEED[m] * 60
                eff = d / 1000 / SPEED[m] * SPEED['walking'] * FACTOR[m]
            r = t / TARGET[c]; r[~np.isfinite(r)] = UNREACH
            ratio[mi, ci] = np.minimum(r, UNREACH)
            for si, s in enumerate(GRAV_S):
                grav[mi, si, ci] = np.nansum(np.exp(-KAPPA[c] * s * eff), axis=1)
    return ratio, grav


def evaluate(I, ratio, grav, want_deso=True):
    """All specs.  Returns V (N, n_indices); with want_deso also S (N, nDeso) district scores
    (higher = better served) and R (N, nDeso) district mean time/target ratio."""
    dinv, pop, keepD = I['dinv'], I['pop'], I['keepD']
    nD = len(I['ud']); B = len(pop)
    nzb = I['dnz'][dinv]; incb = I['dinc'][dinv]
    dsel = I['dpop'] > 0
    V = np.full((N, len(INDICES)), np.nan)
    S = np.full((N, int(keepD.sum())), np.nan) if want_deso else None
    R = np.full((N, int(keepD.sum())), np.nan) if want_deso else None
    unitw = {'building': np.ones(B), 'resident': pop, 'log_pop': np.clip(np.log1p(pop), 0.5, 5.0),
             'district': pop}
    rcache = {}
    for mode, bundle, weights in itertools.product(DEC['mode'], DEC['bundle'], DEC['weights']):
        mi = MODES.index(mode); cis = [CATS.index(c) for c in BUNDLES[bundle]]
        wv = np.array([PRIO[CATS[c]] if weights == 'priority' else 1.0 for c in cis]); wv = wv / wv.sum()
        rb = (ratio[mi, cis] * wv[:, None]).sum(0)          # beyond-target statistic per building
        for meas in DEC['measure']:
            if meas.startswith('gravity'):
                si = GRAV_S.index(float(meas.split('_k')[1]))
                q0 = (grav[mi, si, cis] * wv[:, None]).sum(0); burden = False
            elif meas == 'time_mean':
                q0 = rb; burden = True
            elif meas == 'time_worst':
                q0 = ratio[mi, cis].max(0); burden = True
            else:
                s = float(meas.split('_t')[1])
                q0 = ((ratio[mi, cis] <= s) * wv[:, None]).sum(0); burden = False
            for need in DEC['need']:
                nd = float(need)
                nw = np.clip(np.exp(nd * np.clip(nzb, -3, 3)), 0.25, 4) if nd else 1.0
                q = q0 / nw if burden else q0 * nw          # FAVE legacy: need folded into the value
                g = 1 / q if burden else q                  # goodness (higher = better served)
                for unit in DEC['unit']:
                    i = SPEC_INDEX[(mode, bundle, meas, weights, need, unit)]
                    w = unitw[unit]
                    sw = np.bincount(dinv, w, nD)
                    if unit == 'district':
                        dq = np.bincount(dinv, w * q, nD)[dsel] / sw[dsel]
                        dg = np.bincount(dinv, w * g, nD)[dsel] / sw[dsel]
                        V[i] = indices(dq, dg, np.ones(len(dq)), I['dinc'][dsel])
                    else:
                        V[i] = indices(q, g, w, incb)
                    if want_deso:
                        S[i] = (np.bincount(dinv, w * g, nD) / np.maximum(sw, 1e-12))[keepD]
                        key = (mode, bundle, weights, unit)
                        if key not in rcache:
                            rcache[key] = (np.bincount(dinv, w * rb, nD) / np.maximum(sw, 1e-12))[keepD]
                        R[i] = rcache[key]
    return V, S, R


# ---------------- per-city baseline (cached) ----------------
_LOCK = threading.Lock()
_BASE = {}

def baseline(city):
    with _LOCK:
        if city in _BASE: return _BASE[city]
        t = time.time(); I = inputs(city)
        ratio, grav = travel_arrays(I, I['D'], I['T'])
        V, S, R = evaluate(I, ratio, grav)
        flat = np.nanstd(S, 1) < 1e-9
        k = max(1, int(round(CFG['verdicts']['worst']['share'] * S.shape[1])))
        bot = np.argsort(S, 1)[:, :k]
        mem = np.zeros(S.shape, bool); mem[np.arange(N)[:, None], bot] = True; mem[flat] = False
        out = dict(deso=[str(x) for x in I['ud'][I['keepD']]], deso_pop=I['dpop'][I['keepD']],
                   deso_inc=I['dinc'][I['keepD']], S=S, R=R, V=V, mem=mem, k=k,
                   beyond=R > CFG['verdicts']['beyond']['threshold'],
                   prorich=V[:, INDICES.index(CFG['verdicts']['prorich']['index'])] > 0,
                   seconds=round(time.time() - t, 1))
        _BASE[city] = out
        return out


# ---------------- what-if scenarios ----------------
_SCEN = {}

def scenario_key(city, whatif):
    return hashlib.sha1(json.dumps([city, whatif], sort_keys=True).encode()).hexdigest()[:16]

def _apply_whatif(I, city, whatif):
    """Return (D, T) with the scenario's added / removed POIs.
    whatif = {"added": {cat: [[lon, lat], ...]}, "removed": {cat: [[lon, lat], ...]},
              "changed": [[lon, lat], ...]  (what-if-edited buildings: POIs within 50 m drop out)}."""
    D, T = I['D'].copy(), I['T'].copy()
    bxy, lat0, det = I['bxy'], I['lat0'], I['detour']
    net = DATA / city / 'transit' / 'network.json'
    added, removed = whatif.get('added') or {}, dict(whatif.get('removed') or {})
    changed = np.array(whatif.get('changed') or [], float).reshape(-1, 2)
    if len(changed):
        # FAVE rule (filterFetchedPOIsForWhatIf): a POI within 50 m of a changed building is gone
        ctree = cKDTree(xy(changed, lat0))
        for cat in CATS:
            P = poi_points(DATA / city, cat)
            if not len(P): continue
            dd, _ = ctree.query(xy(P, lat0))
            if (dd < 50).any():
                removed[cat] = (removed.get(cat) or []) + P[dd < 50].tolist()
    for cat in set(added) | set(removed):
        if cat not in CATS: continue
        ci = CATS.index(cat)
        add = np.array(added.get(cat) or [], float).reshape(-1, 2)
        rem = np.array(removed.get(cat) or [], float).reshape(-1, 2)
        if len(rem):
            # the static matrix cannot drop a facility: score the whole category on
            # straight line x detour factor over the remaining + added facilities
            P = poi_points(DATA / city, cat)
            if len(P):
                dd, _ = cKDTree(xy(rem, lat0)).query(xy(P, lat0))
                P = P[dd > 30]
            P = np.vstack([P, add]) if len(add) else P
            if len(P):
                k = min(3, len(P)); dist, _ = cKDTree(xy(P, lat0)).query(bxy, k=k)
                dist = np.asarray(dist).reshape(len(bxy), k)
            for mi in range(len(NET_MODES)):
                D[mi, ci] = np.nan
                if len(P): D[mi, ci, :, :k] = dist * det[mi, ci]
            T[ci] = transit_minutes(net, bxy, P, lat0) if len(P) else np.nan
        elif len(add):
            k = min(3, len(add)); dist, _ = cKDTree(xy(add, lat0)).query(bxy, k=k)
            dist = np.asarray(dist).reshape(len(bxy), k)
            for mi in range(len(NET_MODES)):
                both = np.concatenate([D[mi, ci].astype(float), dist * det[mi, ci]], 1)
                both = np.where(np.isnan(both), np.inf, both)
                both = np.sort(both, 1)[:, :3]; both[~np.isfinite(both)] = np.nan
                D[mi, ci] = both
            ta = transit_minutes(net, bxy, add, lat0)
            both = np.concatenate([T[ci].astype(float), ta.astype(float)], 1)
            both = np.where(np.isnan(both), np.inf, both)
            both = np.sort(both, 1)[:, :3]; both[~np.isfinite(both)] = np.nan
            T[ci] = both
    return D, T

def scenario(city, whatif):
    key = scenario_key(city, whatif)
    with _LOCK:
        if key in _SCEN: return _SCEN[key]
    t = time.time(); I = inputs(city); base = baseline(city)
    D, T = _apply_whatif(I, city, whatif)
    ratio, grav = travel_arrays(I, D, T)
    V, _, _ = evaluate(I, ratio, grav, want_deso=False)
    cfg = CFG['verdicts']['whatif']; j = INDICES.index(cfg['index'])
    before, after = base['V'][:, j], V[:, j]
    holds = after <= before * (1 - float(cfg['min_rel_change']))
    out = dict(key=key, V=V, holds=holds, before=before, after=after,
               n_added=sum(len(v) for v in (whatif.get('added') or {}).values()),
               n_removed=sum(len(v) for v in (whatif.get('removed') or {}).values()) + len(whatif.get('changed') or []),
               seconds=round(time.time() - t, 1))
    with _LOCK:
        _SCEN[key] = out
        while len(_SCEN) > 16: _SCEN.pop(next(iter(_SCEN)))
    return out


# ---------------- verdict vectors ----------------
def conclusion_vector(city, concl):
    """Boolean vector over all N specs: is the verdict true in that version?
    concl = {type: worst|beyond|prorich|whatif, deso? (code or list of codes), match? (all|any), scenario?, polarity?}."""
    t = concl['type']
    if t in ('worst', 'beyond'):
        b = baseline(city)
        # deso: one code, or a list (a map selection): ALL of them get the verdict (match='any': at least one)
        codes = concl['deso'] if isinstance(concl['deso'], list) else [concl['deso']]
        bad = [d for d in codes if d not in b['deso']]
        if bad or not codes:
            raise ValueError(f"district(s) {bad} have too few buildings to rank")
        M = (b['mem'] if t == 'worst' else b['beyond'])[:, [b['deso'].index(d) for d in codes]]
        v = M.any(1) if concl.get('match') == 'any' else M.all(1)
    elif t == 'prorich':
        v = baseline(city)['prorich']
    elif t == 'whatif':
        key = concl.get('scenario')
        sc = next((s for s in _SCEN.values() if s['key'] == key), None)
        if sc is None: raise ValueError('unknown what-if scenario: post it to /robustness/scenario first')
        v = sc['holds']
    else:
        raise ValueError(concl)
    return v if concl.get('polarity', True) else ~v
