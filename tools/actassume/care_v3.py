"""Care-node test v3 (16-17 Dec 2026), after reviewer round 2 (42_round2_verdicts_16dec.md).
- Facilities: fixed register+OSM list (R2 fixes: Gårdsten geocode, no distance/industrial units).
- Transit: GTFS Sverige 2 (Tue 2026-11-10), backward connection scan, arrive by 10:30/10:45/11:00/11:15 (mean),
  access/egress/footpaths straight line x 1.3 at the walking speed, stops within 1000 m.
- Version space = planner-facing choices only (R2): target 10-30, mode walk / walk+transit, walking speed 5/4/3.5,
  poverty = DeSO income quartile / DeSO income third / SCB RegSO area type 1-2 (TAB6586, 2023), closure unit =
  pharmacy / centrum (pharmacies within 300 m = one unit), claim threshold 2/5/10 pt. Measure B (share with <= 1
  unit within reach), all homes. 540 versions.
- N-1 closure test (walk 20, 5 km/h): poor residents stranded (no unit within reach) per closure vs random closure.
- Act-Assume frontier with option-level concessions per frame (greedy actions + 1-swap), kill verdict (R1).
usage: care_v3.py <city> <facilities.csv> <workdir> [K=5]"""
import sys, json, csv, itertools, time, numpy as np, scipy.sparse as sp, warnings
from scipy.sparse.csgraph import dijkstra, connected_components
from scipy.spatial import cKDTree
from shapely.geometry import shape
warnings.filterwarnings('ignore')
sys.path.insert(0, '/Users/pasaaa/Projects/FAVE')
from api.robustness import model
city, ffile, W = sys.argv[1:4]; K = int(sys.argv[4]) if len(sys.argv) > 4 else 5
T0 = time.time(); log = lambda *a: print(f"[{time.time() - T0:6.0f}s]", *a, flush=True)
WALK5 = 5000 / 60; DET = 1.3; MAXMIN = 45
SPEEDS = [5.0, 4.0, 3.5]; ARR = [10 * 3600 + 30 * 60, 10 * 3600 + 45 * 60, 11 * 3600, 11 * 3600 + 15 * 60]

# ---------- homes ----------
I = model.inputs(city); w = I['pop'] > 0
P = I['pop'][w].astype(float); ll = I['ll'][w]; deso = I['deso'][w]
geo = {f['properties']['deso']: f['properties'] for f in json.load(open(model.DATA / city / 'demographics/deso.geojson'))['features']}
ud, inv = np.unique(deso, return_inverse=True); dp = np.bincount(inv, P); dinc = (np.bincount(inv, P * I['inc'][w]) / dp)[inv]
regso = np.array([geo.get(d, {}).get('regso') or '' for d in ud])[inv]
atype = {}
for r in csv.reader(open('/Users/pasaaa/Projects/FAVE_novelty_notes/35_data_first_problem_hunt_16dec/extdata_small/TAB6586.csv', encoding='latin-1')):
    if r[0] == 'Region': hdr = r; j = hdr.index('000008IU 2023'); continue
    try: atype[r[0]] = int(r[j])
    except (ValueError, IndexError): pass
home_at = np.array([atype.get(c, 9) for c in regso])
sc = np.array([111320 * np.cos(np.radians(ll[:, 1].mean())), 110540]); X = ll * sc
log(city, 'homes', len(P), 'residents', int(P.sum()), '| area type 1-2 share', f"{P[home_at <= 2].sum() / P.sum():.0%}", '| unmatched RegSO', f"{P[home_at == 9].sum() / P.sum():.1%}")

# ---------- facilities + candidates ----------
F, Fn = [], []
for r in csv.DictReader(open(ffile, encoding='utf-8')): F.append([float(r['lon']), float(r['lat'])]); Fn.append(r['name'])
F = np.array(F)
G = np.load(f'{W}/graph_{city}.npz'); s_, w_, n_, e_ = G['bbox']
inb = lambda q: (q[:, 0] >= w_) & (q[:, 0] <= e_) & (q[:, 1] >= s_) & (q[:, 1] <= n_)
k_ = inb(F); F = F[k_]; Fn = [a for a, b in zip(Fn, k_) if b]
VC = '/Users/pasaaa/Projects/FAVE_novelty_notes/35_data_first_problem_hunt_16dec/extdata_small/official/vardcentraler_1177_20261216.csv'
HA = '/Users/pasaaa/Projects/FAVE_novelty_notes/35_data_first_problem_hunt_16dec/extdata_small/scb_handel/handel2020.json'
C, Cn, Ck = [], [], []
for r in csv.DictReader(open(VC, encoding='utf-8')):
    try: C.append([float(r['lon']), float(r['lat'])]); Cn.append(r['name']); Ck.append('vårdcentral')
    except ValueError: pass
for f in json.load(open(HA))['features']:
    c = shape(f['geometry']).centroid; C.append([c.x, c.y]); Cn.append(str(f['properties'].get('namn') or f['properties'].get('name') or 'retail centre')); Ck.append('retail centre')
C = np.array(C); keep = inb(C) & (cKDTree(F * sc).query(C * sc)[0] > 150) & (cKDTree(X).query(C * sc)[0] < 2000)
C = C[keep]; Cn = [a for a, b in zip(Cn, keep) if b]; Ck = [a for a, b in zip(Ck, keep) if b]
ALLF = np.vstack([F, C]); nF = len(F)
log('facilities', nF, 'candidates', len(C))

# ---------- walk minutes at 5 km/h (network) ----------
A = sp.csr_matrix((G['data'], G['indices'], G['indptr']), shape=tuple(G['shape']))
nt = cKDTree(G['xy'] * sc); hs, hn = nt.query(X); fs, fn = nt.query(ALLF * sc)
W5 = np.full((len(ALLF), len(X)), np.inf, np.float32)
for a in range(0, len(ALLF), 16):
    D = dijkstra(A, indices=fn[a:a + 16], limit=MAXMIN * WALK5); W5[a:a + 16] = (D[:, hn] + hs[None, :] + fs[a:a + 16, None]) / WALK5
log('walk done')

# ---------- GTFS transit minutes per speed (backward connection scan) ----------
Z = np.load(f'{W}/gtfs_{city}.npz'); S = Z['stops']; cu, cv, cd, ca, ctr = [Z[k].tolist() for k in ('u', 'v', 'd', 'a', 'trip')]
fp = [[] for _ in range(len(S))]
for (a_, b_), d_ in zip(Z['fp'], Z['fpd']): fp[a_].append((b_, d_)); fp[b_].append((a_, d_))
st = cKDTree(S * sc); ntrip = max(ctr) + 1
hd, hj = st.query(X, k=16, distance_upper_bound=1000); hd = np.where(np.isfinite(hd), hd, np.inf); hj = np.minimum(hj, len(S) - 1)
order = np.argsort(cd)[::-1].tolist()
def scan(fx, speed, T):
    vm = speed * 1000 / 60
    ld = [-1e18] * len(S)
    for j in st.query_ball_point(fx * sc, 1000):
        ld[j] = max(ld[j], T - np.hypot(*((S[j] - fx) * sc)) * DET / vm * 60)
    ok = bytearray(ntrip); lo = T - 80 * 60
    for i in order:
        d = cd[i]
        if d > T: continue
        if d < lo: break
        t = ctr[i]
        if ok[t] or ca[i] <= ld[cv[i]]:
            ok[t] = 1; u = cu[i]
            if d > ld[u]:
                ld[u] = d
                for w2, dist in fp[u]:
                    x = d - dist * DET / vm * 60
                    if x > ld[w2]: ld[w2] = x
    return np.array(ld)
TR = {}
for sp_ in SPEEDS:
    vm = sp_ * 1000 / 60; acc = hd * DET / vm * 60          # seconds
    M = np.full((len(ALLF), len(X)), np.inf, np.float32)
    for f in range(len(ALLF)):
        tot = np.zeros(len(X)); okh = np.ones(len(X), bool)
        for T in ARR:
            ld = scan(ALLF[f], sp_, T); best = np.min(T - ld[hj] + acc, axis=1)
            tot += best; okh &= np.isfinite(best) & (best < 3 * 3600)
        M[f] = np.where(okh, tot / len(ARR) / 60, np.inf)
    TR[sp_] = M; log('transit speed', sp_, 'done')
TIME = {}
for sp_ in SPEEDS:
    wk = W5 * (5.0 / sp_); TIME[('walk', sp_)] = wk; TIME[('walk+transit', sp_)] = np.minimum(wk, TR[sp_])
# centrum units: facilities (and candidates) within 300 m single linkage
pr = cKDTree(ALLF * sc).query_pairs(300, output_type='ndarray')
_, unit = connected_components(sp.coo_matrix((np.ones(len(pr)), (pr[:, 0], pr[:, 1])), shape=(len(ALLF),) * 2), directed=False)
log('centrum units among existing facilities', len(np.unique(unit[:nF])))
np.savez_compressed(f'{W}/v3_{city}.npz', ALLF=ALLF, nF=nF, W5=W5, **{f'TR{int(10 * k)}': v for k, v in TR.items()}, unit=unit, P=P, ll=ll, dinc=dinc, home_at=home_at)

# ---------- versions ----------
TARGETS = [10, 15, 20, 25, 30]; MODES = ['walk', 'walk+transit']; POV = ['quartile', 'third', 'areatype']; CLOS = ['pharmacy', 'centrum']; DELTAS = [.02, .05, .10]
def poor_of(p):
    if p == 'areatype': return home_at <= 2
    cut = .25 if p == 'quartile' else 1 / 3
    o = np.argsort(dinc, kind='stable'); cm = np.cumsum(P[o]) / P.sum(); m = np.zeros(len(P), bool); m[o[cm <= cut]] = True; return m
POOR = {p: poor_of(p) for p in POV}
BASE = [(m, t, s, c) for m in MODES for t in TARGETS for s in SPEEDS for c in CLOS]
def counts(sel, m, t, s, c):
    idx = list(range(nF)) + [nF + j for j in sel]; R = TIME[(m, s)][idx] <= t
    if c == 'pharmacy': return R.sum(0)
    u = unit[idx]; return np.array([np.unique(u[R[:, h]]).size for h in range(R.shape[1])]) if False else _ucount(R, u)
def _ucount(R, u):
    uu, ui = np.unique(u, return_inverse=True); out = np.zeros((len(uu), R.shape[1]), bool)
    for k in range(len(uu)): out[k] = R[ui == k].any(0)
    return out.sum(0)
def gaps(sel):
    g = {}
    for b in BASE:
        cnt = counts(sel, *b)
        for p in POV:
            q = POOR[p]; g[b + (p,)] = np.average(cnt[q] <= 1, weights=P[q]) - np.average(cnt[~q] <= 1, weights=P[~q])
    return g
g0 = gaps([])
log('GAP TABLE (measure B, poor vs rest, pharmacy unit, quartile):')
for m in MODES:
    print('   ', m, ' '.join(f"{t}min:{100 * g0[(m, t, 5.0, 'pharmacy', 'quartile')]:+.0f}" for t in TARGETS), '| 3.5 km/h:', ' '.join(f"{100 * g0[(m, t, 3.5, 'pharmacy', 'quartile')]:+.0f}" for t in TARGETS))
print('    area type 1-2, walk 5 km/h:', ' '.join(f"{100 * g0[('walk', t, 5.0, 'pharmacy', 'areatype')]:+.0f}" for t in TARGETS), '| centrum unit:', ' '.join(f"{100 * g0[('walk', t, 5.0, 'centrum', 'areatype')]:+.0f}" for t in TARGETS))

# ---------- N-1 closure test ----------
Wk = TIME[('walk', 5.0)][:nF] <= 20; cnt = Wk.sum(0); q = POOR['quartile']
strand = np.array([P[q & Wk[f] & (cnt == 1)].sum() for f in range(nF)]); strand_all = np.array([P[Wk[f] & (cnt == 1)].sum() for f in range(nF)])
o = np.argsort(-strand)
log(f'N-1 (walk 20 min, 5 km/h): poor residents stranded if ONE pharmacy closes; median closure {np.median(strand):.0f}, mean {strand.mean():.0f}')
for f in o[:6]: print(f"    {Fn[f][:34]:34} strands poor {strand[f]:6.0f} of {strand_all[f]:6.0f} total ({strand[f] / max(strand_all[f], 1):.0%} poor; city poor share 25%) | percentile {np.mean(strand <= strand[f]):.0%}")
json.dump(dict(gaps={'|'.join(map(str, k)): v for k, v in g0.items()}, strand=[dict(name=Fn[f], poor=float(strand[f]), total=float(strand_all[f])) for f in o]), open(f'{W}/v3_{city}_gaps.json', 'w'))

# ---------- Act-Assume frontier, option-level concessions ----------
AX = ['mode', 'target', 'speed', 'poverty', 'closure', 'delta']; ORD = {'target', 'speed', 'delta'}
vals = dict(mode=MODES, target=TARGETS, speed=SPEEDS, poverty=POV, closure=CLOS, delta=DELTAS)
VV = [(m, t, s, p, c, dl) for m in MODES for t in TARGETS for s in SPEEDS for p in POV for c in CLOS for dl in DELTAS]
def subsets(d):
    o_ = vals[d]
    if d in ORD: return [tuple(o_[a:b]) for a in range(len(o_)) for b in range(a + 1, len(o_) + 1)]
    return [x for r in range(1, len(o_) + 1) for x in itertools.combinations(o_, r)]
SUB = {d: subsets(d) for d in AX}; BOX = list(itertools.product(*[SUB[d] for d in AX]))
Mb = np.ones((len(BOX), len(VV)), bool)
for i, d in enumerate(AX):
    col = [v[i] for v in VV]; mem = {s_: np.array([x in s_ for x in col]) for s_ in SUB[d]}; Mb &= np.array([mem[b[i]] for b in BOX])
def fails(sel):
    g = gaps(sel); return np.array([g[(m, t, s, c, p)] > dl for (m, t, s, p, c, dl) in VV])
FR = {'all': dict(vals),
      'A walk-dependent (placeholder)': dict(mode=('walk',), target=(10, 15, 20), speed=(4.0, 3.5), poverty=('quartile', 'areatype'), closure=CLOS, delta=(.02, .05)),
      'B regional (placeholder)': dict(mode=('walk+transit',), target=(15, 20, 25, 30), speed=(5.0,), poverty=('quartile', 'third'), closure=('pharmacy',), delta=(.05, .10))}
FM = {n: np.array([all(set(s_) <= set(fr[d]) for d, s_ in zip(AX, b)) for b in BOX]) for n, fr in FR.items()}
FC = {n: np.array([sum(len(fr[d]) - len(s_) for d, s_ in zip(AX, b)) for b in BOX]) for n, fr in FR.items()}
VF = {n: np.array([all(v[i] in fr[d] for i, d in enumerate(AX)) for v in VV]) for n, fr in FR.items()}
def conc(fl, n):
    ok = FM[n] & ~(Mb & fl[None, :]).any(1)
    if not ok.any(): return None, []
    c = FC[n][ok].min(); return int(c), np.nonzero(ok & (FC[n] == c))[0]
def say(b, n):
    fr = FR[n]; out = []
    for d, s_ in zip(AX, b):
        if set(s_) == set(fr[d]): continue
        out.append(f"{d} {s_[0]}–{s_[-1]}" if d in ORD and len(s_) > 1 else f"{d} = {s_[0]}" if len(s_) == 1 else f"{d} ∈ {{{', '.join(map(str, s_))}}}")
    return ' & '.join(out) or '(nothing)'
def kind(b, n):
    ch = [d for d, s_ in zip(AX, b) if set(s_) != set(FR[n][d])]
    return 'none' if not ch else ('single-threshold' if len(ch) == 1 and ch[0] in ORD else '+'.join(ch))
FCACHE = {}
def fails_c(sel):
    k = tuple(sorted(sel))
    if k not in FCACHE: FCACHE[k] = fails(list(k))
    return FCACHE[k]
res = {}; allkinds = []
for n in FR:
    sel = []; rows = []
    for k in range(K + 1):
        if k:
            best = None
            for j in range(len(C)):
                if j in sel: continue
                fl = fails_c(sel + [j]); c, _ = conc(fl, n); key = (99 if c is None else c, int((VF[n] & fl).sum()))
                if best is None or key < best[0]: best = (key, j)
            sel = sel + [best[1]]
        fl = fails_c(sel); c, idx = conc(fl, n); boxes = [BOX[i] for i in idx]; kinds = sorted({kind(b, n) for b in boxes}); allkinds += [x for x in kinds if x != 'none']
        rows.append(dict(k=k, sites=[Cn[j] for j in sel], fail=int((VF[n] & fl).sum()), of=int(VF[n].sum()), conc=c, kinds=kinds, say=[say(b, n) for b in boxes[:5]]))
        log(f"[{n}] k={k} fail {rows[-1]['fail']}/{rows[-1]['of']} | concede {c} option(s): " + (' || '.join(say(b, n) for b in boxes[:3]) if boxes else 'NONE POSSIBLE') + (f" | +{Cn[sel[-1]][:30]} ({Ck[sel[-1]]})" if k else ''))
    res[n] = rows
rng = np.random.default_rng(5)
for k in (1, 3, 5):
    r = [int(fails_c(list(rng.choice(len(C), k, replace=False))).sum()) for _ in range(20)]
    log(f'random {k} sites, all frame: fails median {np.median(r):.0f} (min {min(r)}) of {len(VV)}')
log('VERDICT:', 'KILL (all single thresholds)' if allkinds and all(x == 'single-threshold' for x in allkinds) else 'PASS candidate', sorted(set(allkinds)))
json.dump(res, open(f'{W}/v3_{city}_frontier.json', 'w'), indent=1, default=str)
