"""'Act or Assume?' — exact Pareto frontier of city actions vs conceded planner statements (17 Dec 2026).

Claim (N-1, per version v): every single closure of an unprotected existing pharmacy leaves at most X poor residents
with no pharmacy unit within reach. Version axes (planner-facing): mode, target, walking speed, poverty definition,
closure unit (pharmacy / centrum), X. Actions: protect an existing pharmacy, add one at a vårdcentral, add one at a
retail centre. A concession keeps a sub-box of options (ordinal axes contiguous); its cost = options dropped.
For k = 0..K the MILP (scipy/HiGHS) minimises options dropped s.t. <= k actions; equally cheap statements and
alternative action sets are enumerated with no-good cuts. Every version is then labelled with WHY it holds:
'asis' (true without actions), 'acted' (true only with the actions), 'false', or 'assumed' (outside the kept box).

Data: frontend/assets/data/cities/<city>/actassume/{model.npz, meta.json} (tools/actassume/bake_model.py).
Local only: numpy + scipy; no network."""
import itertools, json, time
from functools import lru_cache
from pathlib import Path
import numpy as np
import scipy.sparse as sp
from scipy.optimize import milp, LinearConstraint, Bounds

DATA = Path(__file__).resolve().parents[2] / 'frontend/assets/data/cities'
FRAMES = json.load(open(Path(__file__).with_name('actassume_frames.json'), encoding='utf-8'))
ORD = {'target', 'speed', 'X'}
X_OPTS = [2000, 5000, 10000]


class Model:
    def __init__(self, city):
        d = DATA / city / 'actassume'
        self.meta = json.load(open(d / 'meta.json', encoding='utf-8'))
        z = np.load(d / 'model.npz')
        self.P = z['P'].astype(float); self.ll = z['ll']; self.poor = z['poor']
        self.base = z['base']; self.only = z['only']
        self.axes = dict(self.meta['axes']); self.axes['X'] = X_OPTS
        self.AX = ['mode', 'target', 'speed', 'poverty', 'closure', 'X']
        self.combos = [tuple(c) for c in self.meta['combos']]
        self.cidx = {(m, int(t), float(s), u): i for i, (m, t, s, u) in enumerate(self.combos)}
        self.nF = len(self.meta['facilities']); self.nC = len(self.meta['candidates'])
        self.ckind = [c['kind'] for c in self.meta['candidates']]
        lab = lambda d: f"{d['name']} · {d['district']}" if d.get('district') else d['name']
        self.fname = [lab(f) for f in self.meta['facilities']]; self.cname = [lab(c) for c in self.meta['candidates']]
        POV = self.axes['poverty']
        rp, r_, ep, e_, hp, h_ = (z[k] for k in ('reach_ptr', 'reach', 'ej_ptr', 'ej', 'home_ptr', 'home'))
        # strand groups per (combo, poverty): j -> [(reach tuple, poor weight, group id)]
        self.sg = {}; self.ghomes = {}; self.sg_all = {}
        for g in range(len(z['b'])):
            if z['b'][g] != 1: continue
            ej = e_[ep[g]:ep[g + 1]]
            if not len(ej): continue
            homes = h_[hp[g]:hp[g + 1]]; reach = tuple(r_[rp[g]:rp[g + 1]].tolist()); ci = int(z['combo'][g])
            self.ghomes[g] = homes
            for j in ej.tolist(): self.sg_all.setdefault(ci, {}).setdefault(j, []).append((reach, g))
            for pi, p in enumerate(POV):
                wp = float(self.P[homes][self.poor[pi][homes]].sum())
                if wp <= 0: continue
                for j in ej.tolist(): self.sg.setdefault((ci, p), {}).setdefault(j, []).append((reach, wp, g))

    def versions(self, frv):
        return list(itertools.product(*[frv[a] for a in self.AX]))

    def ckey(self, v):
        return self.cidx[(v[0], int(v[1]), float(v[2]), v[4])]

    def stranded(self, v, add, prot):
        """worst single closure under actions: (poor stranded, facility index)"""
        add = set(add); prot = set(prot); worst, wj = 0.0, None
        for j, lst in self.sg.get((self.ckey(v), v[3]), {}).items():
            if j in prot: continue
            s = sum(wp for reach, wp, _ in lst if not add.intersection(reach))
            if s > worst: worst, wj = s, j
        return worst, wj

    def holds(self, v, add, prot):
        return self.stranded(v, add, prot)[0] <= v[5] + 1e-6


@lru_cache(maxsize=4)
def model(city):
    return Model(city)


def _frame(M, frame):
    fr = FRAMES.get(frame, FRAMES['all']) if isinstance(frame, str) else frame
    frv = {a: [o for o in M.axes[a] if o in fr.get(a, M.axes[a])] for a in M.AX}
    return frv, fr.get('actions', ['add_vc', 'add_retail', 'protect']), fr.get('label', frame if isinstance(frame, str) else 'custom')


def _statement(frv, box):
    out = []
    for a in frv:
        s = box[a]
        if set(s) == set(frv[a]): continue
        if a in ORD and len(s) > 1: out.append(f"{a} {s[0]}–{s[-1]}")
        elif len(s) == 1: out.append(f"{a} = {s[0]}")
        else: out.append(f"{a} ∈ {{{', '.join(map(str, s))}}}")
    return ' & '.join(out) or 'nothing assumed'


def frontier(city, frame='all', K=5, keep=None, n_alt=6):
    """Exact Pareto ladder. keep = {axis: [options that may NOT be conceded]} (the 'buy back' interaction)."""
    t0 = time.time(); M = model(city); frv, acts, label = _frame(M, frame); VV = M.versions(frv)
    col, lb, ub = {}, [], []
    def var(key, hi=1): col[key] = len(lb); lb.append(0); ub.append(hi); return col[key]
    for c in range(M.nC): var(('x', c), 1 if M.ckind[c] in acts else 0)
    for j in range(M.nF): var(('p', j), 1 if 'protect' in acts else 0)
    for a in M.AX:
        for o in frv[a]: var(('k', a, o))
    for i in range(len(VV)): var(('inc', i))
    rows, lo, hi = [], [], []
    def row(c_, a_, b_): rows.append(c_); lo.append(a_); hi.append(b_)
    for a in M.AX:
        row({col[('k', a, o)]: 1 for o in frv[a]}, 1, np.inf)
        if a in ORD:
            o_ = frv[a]
            for x, y, z in itertools.combinations(range(len(o_)), 3):
                row({col[('k', a, o_[y])]: 1, col[('k', a, o_[x])]: -1, col[('k', a, o_[z])]: -1}, -1, np.inf)
        for o in (keep or {}).get(a, []):
            if o in frv[a]: row({col[('k', a, o)]: 1}, 1, 1)
    D = len(M.AX); Z = {}
    for i, v in enumerate(VV):
        row({**{col[('k', a, o)]: 1 for a, o in zip(M.AX, v)}, col[('inc', i)]: -1}, -np.inf, D - 1)
        for j, lst in M.sg.get((M.ckey(v), v[3]), {}).items():
            coefs, const = {}, 0.0
            for reach, wp, _ in lst:
                if not reach: const += wp; continue
                if reach not in Z:
                    Z[reach] = var(('z', reach)); row({Z[reach]: 1, **{col[('x', c)]: 1 for c in reach}}, 1, np.inf)
                coefs[Z[reach]] = coefs.get(Z[reach], 0) + wp
            big = const + sum(coefs.values()) + 1
            coefs[col[('inc', i)]] = big; coefs[col[('p', j)]] = -big
            row(coefs, -np.inf, v[5] - const + big)
    nact = [col[('x', c)] for c in range(M.nC)] + [col[('p', j)] for j in range(M.nF)]
    keepc = [col[('k', a, o)] for a in M.AX for o in frv[a]]; nopt = len(keepc)
    A = sp.lil_matrix((len(rows), len(lb)))
    for r, rr in enumerate(rows):
        for c, v in rr.items(): A[r, c] = v
    A = A.tocsr(); integ = np.ones(len(lb))
    def run(extra):
        cobj = np.zeros(len(lb)); cobj[keepc] = -1; cobj[nact] = 1e-3
        if extra:
            E = sp.lil_matrix((len(extra), len(lb)))
            for r, (rr, _, _) in enumerate(extra):
                for c, v in rr.items(): E[r, c] = v
            AA = sp.vstack([A, E.tocsr()]); L = lo + [e[1] for e in extra]; U = hi + [e[2] for e in extra]
        else: AA, L, U = A, lo, hi
        return milp(cobj, constraints=LinearConstraint(AA, L, U), integrality=integ, bounds=Bounds(lb, ub), options=dict(time_limit=120))
    def decode(x):
        add = [c for c in range(M.nC) if x[col[('x', c)]]]; prot = [j for j in range(M.nF) if x[col[('p', j)]]]
        box = {a: [o for o in frv[a] if x[col[('k', a, o)]]] for a in M.AX}
        return add, prot, box
    def acts_json(add, prot):
        return ([dict(type=M.ckind[c], i=c, name=M.cname[c]) for c in add] +
                [dict(type='protect', i=j, name=M.fname[j]) for j in prot])
    rungs = []
    for k in range(K + 1):
        kr = ({c: 1 for c in nact}, -np.inf, k); r = run([kr])
        if r.x is None: rungs.append(dict(k=k, feasible=False)); continue
        x = np.round(r.x).astype(int); add, prot, box = decode(x); kept = int(x[keepc].sum())
        alts = [dict(box=box, text=_statement(frv, box))]; cuts = []; kv = x[keepc]
        for _ in range(n_alt - 1):
            cuts.append(({keepc[i]: (1 if b == 0 else -1) for i, b in enumerate(kv)}, 1 - int(kv.sum()), np.inf))
            r2 = run([kr, ({c: 1 for c in keepc}, kept, np.inf)] + cuts)
            if r2.x is None: break
            x2 = np.round(r2.x).astype(int); kv = x2[keepc]; _, _, b2 = decode(x2)
            alts.append(dict(box=b2, text=_statement(frv, b2)))
        core = {a: [o for o in frv[a] if all(o not in al['box'][a] for al in alts)] for a in M.AX}   # conceded by all
        states = []
        for v in VV:
            inbox = all(o in box[a] for a, o in zip(M.AX, v))
            if not inbox: states.append('assumed'); continue
            states.append('asis' if M.holds(v, [], []) else ('acted' if M.holds(v, add, prot) else 'false'))
        rungs.append(dict(k=k, feasible=True, conceded=nopt - kept, actions=acts_json(add, prot), alternatives=alts,
                          core_conceded=core, states=states))
    return dict(city=city, frame=label, axes=frv, versions=[list(v) for v in VV], actions_allowed=acts, rungs=rungs,
                keep=keep or {}, ms=round(1000 * (time.time() - t0)))


def meta(city):
    M = model(city)
    return dict(city=city, axes=M.axes, frames={k: v for k, v in FRAMES.items() if not k.startswith('_')},
                facilities=[dict(i=i, name=M.fname[i], lon=f['lon'], lat=f['lat']) for i, f in enumerate(M.meta['facilities'])],
                candidates=[dict(i=c, name=M.cname[c], kind=M.ckind[c], lon=d['lon'], lat=d['lat']) for c, d in enumerate(M.meta['candidates'])],
                sources=M.meta.get('sources', {}),
                claim='Every single closure of an unprotected pharmacy leaves at most X poorer residents with no pharmacy within reach.')


def available(city):
    return (DATA / city / 'actassume' / 'model.npz').exists()


def footprint(city, version, add=(), protect=()):
    """Map layer for one version under the actions: worst remaining closure + its stranded homes, and the
    sole dependants of each protected pharmacy (what protecting it bought)."""
    M = model(city); v = (version['mode'], int(version['target']), float(version['speed']), version['poverty'],
                          version['closure'], int(version.get('X', 5000)))
    pi = M.axes['poverty'].index(v[3]); add = set(add); prot = set(protect)
    worst, wj = M.stranded(v, add, prot)
    def homes_of(j, only_unreached):
        out = []
        for reach, g in M.sg_all.get(M.ckey(v), {}).get(j, []):
            if only_unreached and add.intersection(reach): continue
            out.append(M.ghomes[g])
        # include non-poor sole dependants too (groups were split by poverty only through weights)
        return np.unique(np.concatenate(out)) if out else np.zeros(0, int)
    def pack(h):
        return [[round(float(M.ll[i][0]), 5), round(float(M.ll[i][1]), 5), round(float(M.P[i]), 1), bool(M.poor[pi][i])] for i in h]
    return dict(version=list(v), worst=dict(i=wj, name=M.fname[wj] if wj is not None else None, poor_stranded=round(worst),
                                            ok=worst <= v[5] + 1e-6, homes=pack(homes_of(wj, True)) if wj is not None else []),
                protected=[dict(i=j, name=M.fname[j], homes=pack(homes_of(j, False))) for j in prot])
