"""Reason Grid layout optimiser.

Every specification is one cell of a 2-D grid; decisions are nested on the two axes
(outer -> inner), and each decision's options have an order.  A product set (a minimal reason,
or a belief box) is drawn as runs_x * runs_y rectangles.  We search the layout (axis split,
nesting order, option order) that minimises the total number of rectangles, i.e. makes the
logic look like as few solid blocks as possible.

Search: steepest-descent local search with restarts (fast, a few seconds).  The exact /
constrained version (shared layout over many conclusions, adjacency constraints, optimality
proof) is the planned ASP formulation; see grid_asp.py once written.
"""
import itertools, random, numpy as np
from . import reason as r
from .model import CFG

DECS, DEC = r.DECS, r.DEC
SIZE = {d: len(DEC[d]) for d in DECS}
MAX_ASPECT = float(CFG['layout']['max_aspect'])         # keep the grid roughly square (no 12 x 144 grids)

def _prod(ds): return int(np.prod([SIZE[d] for d in ds])) if ds else 1
def ok_split(X, Y):
    a, b = _prod(X), _prod(Y); return a >= b and a / b <= MAX_ASPECT     # landscape: fits a screen

def _runs(order, levels, box):
    if not order: return 1
    ind = np.ones([SIZE[d] for d in order], bool)
    for ax, d in enumerate(order):
        allowed = np.array([o in box.get(d, DEC[d]) for o in levels[d]])
        sh = [1] * len(order); sh[ax] = -1
        ind &= allowed.reshape(sh)
    f = ind.ravel().astype(np.int8)
    return int((np.diff(np.r_[0, f]) == 1).sum())

def _default_layout():
    # plain order: config layout.plain if it covers every decision, else the squarest split
    P = CFG['layout'].get('plain') or {}
    if sorted(P.get('X', []) + P.get('Y', [])) == sorted(DECS):
        return dict(X=list(P['X']), Y=list(P['Y']), levels={d: list(DEC[d]) for d in DECS})
    best = None
    for k in range(1, len(DECS)):
        for X in itertools.combinations(DECS, k):
            X = list(X); Y = [d for d in DECS if d not in X]
            if ok_split(X, Y):
                a = _prod(X) / _prod(Y)
                if best is None or a < best[0]: best = (a, X, Y)
    return dict(X=best[1], Y=best[2], levels={d: list(DEC[d]) for d in DECS})

def fragments(L, box): return _runs(L['X'], L['levels'], box) * _runs(L['Y'], L['levels'], box)
def cost(L, items, w=None): return sum(fragments(L, b) * (w[i] if w else 1) for i, b in enumerate(items))

def _random(rng):
    while True:
        ds = DECS[:]; rng.shuffle(ds); k = rng.randint(1, len(ds) - 1)
        if ok_split(ds[:k], ds[k:]): break
    return dict(X=ds[:k], Y=ds[k:], levels={d: rng.sample(DEC[d], SIZE[d]) for d in DECS})

def _neighbours(L):
    X, Y, lv = L['X'], L['Y'], L['levels']; a = X + Y; nx = len(X)
    for i, j in itertools.combinations(range(len(a)), 2):
        b = a[:]; b[i], b[j] = b[j], b[i]
        if ok_split(b[:nx], b[nx:]): yield dict(X=b[:nx], Y=b[nx:], levels=lv)
    for k in (nx - 1, nx + 1):
        if 1 <= k < len(a) and ok_split(a[:k], a[k:]): yield dict(X=a[:k], Y=a[k:], levels=lv)
    for d in DECS:
        for i, j in itertools.combinations(range(SIZE[d]), 2):
            l2 = dict(lv); l2[d] = lv[d][:]; l2[d][i], l2[d][j] = l2[d][j], l2[d][i]
            yield dict(X=X, Y=Y, levels=l2)

def optimise(items, restarts=8, seed=0, w=None):
    rng = random.Random(seed)
    best, bc = DEFAULT_LAYOUT, cost(DEFAULT_LAYOUT, items, w)
    for _ in range(restarts):
        L = _random(rng); c = cost(L, items, w)
        while True:
            nb = min(_neighbours(L), key=lambda n: cost(n, items, w)); nc = cost(nb, items, w)
            if nc >= c: break
            L, c = nb, nc
        if c < bc: best, bc = L, c
    return best, bc

def belief_box(beliefs, pins=None):
    box = {}
    for b in beliefs:
        for d, opts in r.BELIEFS[b]['restrict'].items():
            box[d] = sorted(set(box.get(d, DEC[d])) & set(opts), key=DEC[d].index)
    for d, o in (pins or {}).items(): box[d] = [o]
    return box


DEFAULT_LAYOUT = _default_layout()
