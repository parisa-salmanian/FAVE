"""Reason Grid layout as an Answer Set Program (clingo).

Chooses (1) which decisions go on the x axis (the rest on y), (2) the nesting depth of each
decision on its axis, (3) the order of options inside each decision, so that a set of product
sets ("items": minimal reasons of MANY conclusions + belief boxes) is drawn with as few
rectangles as possible.  One layout is shared by all conclusions, so the picture does not
reshuffle when the user clicks another area.

Fragments of an item on one axis = (product of |allowed options| of the decisions nested
OUTSIDE its innermost restricted decision) x (runs of that innermost decision in option order).
This ignores rare 'wrap-around' merges, so it is an upper bound; the exact count is re-evaluated
in Python (layout.fragments).  Item cost = x-fragments * y-fragments.

Ontology (adjacency) rules: options of the same family stay next to each other
(gravity kappas; within-target thresholds; time measures) and ordinal options stay in order
(need 0 < 0.5 < 1; kappa 0.5 < 1 < 2; threshold 0.75 < 1 < 1.5) up to reversal.
"""
import itertools, time, math, clingo, numpy as np
from . import reason as r, layout as LY
from .reason import q, DECS, DEC
from .model import CFG

FAMILIES = [tuple(x) for x in CFG['layout']['families']]
ORDINAL = [tuple(x) for x in CFG['layout']['ordinal']]

PROGRAM = '''
1 { chosen(K) : xset(K) } 1.
axis(D,x) :- chosen(K), inx(K,D).
axis(D,y) :- dec(D), not axis(D,x).
axn(x). axn(y).
1 { depth(D,P) : P = 0..maxd } 1 :- dec(D).
:- depth(D1,P), depth(D2,P), D1 < D2, axis(D1,A), axis(D2,A).
hasdepth(A,P) :- depth(D,P), axis(D,A).
:- depth(D,P), P > 0, axis(D,A), not hasdepth(A,P-1).

1 { pos(D,O,P) : P = 0..N-1 } 1 :- lev(D,O), size(D,N).
:- pos(D,O1,P), pos(D,O2,P), O1 != O2.
:- first2(D,O1,O2), pos(D,O1,P1), pos(D,O2,P2), P1 > P2.          % break mirror symmetry

% ontology: families contiguous, ordinal families monotone
:- fam(F,D), M = #max{ P : pos(D,O,P), infam(F,O) }, L = #min{ P : pos(D,O,P), infam(F,O) }, famsize(F,S), M - L != S - 1.
:- ordnext(D,O1,O2), ordnext(D,O2,O3), pos(D,O1,P1), pos(D,O2,P2), pos(D,O3,P3), P1 < P2, P3 < P2.
:- ordnext(D,O1,O2), ordnext(D,O2,O3), pos(D,O1,P1), pos(D,O2,P2), pos(D,O3,P3), P1 > P2, P3 > P2.

start(I,D,0) :- restr(I,D), pos(D,O,0), in(I,D,O).
start(I,D,P) :- restr(I,D), pos(D,O,P), in(I,D,O), P > 0, pos(D,O2,P-1), not in(I,D,O2).
runs(I,D,R)  :- restr(I,D), R = #count{ P : start(I,D,P) }.
deeper(I,D)  :- restr(I,D), axis(D,A), depth(D,P), restr(I,D2), axis(D2,A), depth(D2,P2), P2 > P.
inner(I,A,D) :- restr(I,D), axis(D,A), not deeper(I,D).
hasr(I,A)    :- inner(I,A,_).
pr(I,A,0,1)  :- hasr(I,A).
pr(I,A,K+1,V*S) :- pr(I,A,K,V), inner(I,A,D), depth(D,P), K < P, axis(D2,A), depth(D2,K), sz(I,D2,S).
fax(I,A,V*R) :- inner(I,A,D), depth(D,P), pr(I,A,P,V), runs(I,D,R), V*R <= 64.
fax(I,A,65)  :- inner(I,A,D), depth(D,P), pr(I,A,P,V), runs(I,D,R), V*R > 64.   % avoid integer overflow
fax(I,A,1)   :- item(I), axn(A), not hasr(I,A).
frag(I,F*G)  :- fax(I,x,F), fax(I,y,G), F*G <= 64.
frag(I,64)   :- fax(I,x,F), fax(I,y,G), F*G > 64.        % cap: a shattered item costs 64
#minimize { F*W,I : frag(I,F), weight(I,W) }.
#show axis/2. #show depth/2. #show pos/3.
'''

def facts(items, weights=None):
    f = [f'#const maxd={len(DECS) - 1}.']
    for d in DECS:
        f.append(f'dec({q(d)}). size({q(d)},{len(DEC[d])}).')
        for o in DEC[d]: f.append(f'lev({q(d)},{q(o)}).')
        if len(DEC[d]) > 1: f.append(f'first2({q(d)},{q(DEC[d][0])},{q(DEC[d][1])}).')
    sz = {d: len(DEC[d]) for d in DECS}
    k = 0
    for n in range(1, len(DECS)):
        for X in itertools.combinations(DECS, n):
            px = math.prod(sz[d] for d in X); py = math.prod(sz[d] for d in DECS) // px
            if px >= py and px / py <= LY.MAX_ASPECT:          # landscape
                f.append(f'xset({k}).' + ''.join(f'inx({k},{q(d)}).' for d in X)); k += 1
    for i, (d, opts) in enumerate(FAMILIES):
        f.append(f'fam({i},{q(d)}). famsize({i},{len(opts)}).' + ''.join(f'infam({i},{q(o)}).' for o in opts))
    for d, opts in ORDINAL:
        for a, b in zip(opts, opts[1:]): f.append(f'ordnext({q(d)},{q(a)},{q(b)}).')
    for i, box in enumerate(items):
        f.append(f'item({i}). weight({i},{(weights or [1]*len(items))[i]}).')
        for d in DECS:
            allowed = box.get(d, DEC[d])
            if len(allowed) < len(DEC[d]):
                f.append(f'restr({i},{q(d)}).' + ''.join(f'in({i},{q(d)},{q(o)}).' for o in allowed))
            f.append(f'sz({i},{q(d)},{len(allowed)}).')
    return '\n'.join(f)

def hint_facts(L):
    h = [f'hx({q(d)}).' for d in L['X']]
    h += [f'hdepth({q(d)},{k}).' for ax in (L['X'], L['Y']) for k, d in enumerate(ax)]
    h += [f'hpos({q(d)},{q(o)},{p}).' for d in DECS for p, o in enumerate(L['levels'][d])]
    return '\n'.join(h) + '''
#heuristic axis(D,x) : hx(D). [5,true]
#heuristic depth(D,P) : hdepth(D,P). [5,true]
#heuristic pos(D,O,P) : hpos(D,O,P). [5,true]
'''

def solve(items, time_limit=60, weights=None, hint=None):
    t0 = time.time()
    ctl = clingo.Control(['--warn=none', '-t', '4'] + (['--heuristic=Domain'] if hint else []))
    ctl.add('base', [], PROGRAM + facts(items, weights) + (hint_facts(hint) if hint else '')); ctl.ground([('base', [])])
    t_ground = time.time() - t0
    best = {}
    def on_model(m):
        best['syms'] = [str(s) for s in m.symbols(shown=True)]; best['cost'] = m.cost[0] if m.cost else 0
        best['proven'] = m.optimality_proven
    with ctl.solve(on_model=on_model, async_=True) as h:
        finished = h.wait(time_limit)
        if not finished: h.cancel()
        res = h.get()
    if 'syms' not in best: return None
    axis, depth, pos = {}, {}, {}
    for s in best['syms']:
        args = s[s.index('(') + 1:-1].split(',')
        if s.startswith('axis('): axis[args[0].strip('"')] = args[1]
        elif s.startswith('depth('): depth[args[0].strip('"')] = int(args[1])
        elif s.startswith('pos('): pos.setdefault(args[0].strip('"'), {})[args[1].strip('"')] = int(args[2])
    X = sorted([d for d in DECS if axis[d] == 'x'], key=depth.get)
    Y = sorted([d for d in DECS if axis[d] == 'y'], key=depth.get)
    levels = {d: sorted(DEC[d], key=pos[d].get) for d in DECS}
    L = dict(X=X, Y=Y, levels=levels)
    return dict(layout=L, asp_cost=best['cost'], exact=LY.cost(L, items),
                proven=bool(finished and res.exhausted), ground_s=round(t_ground, 1),
                solve_s=round(time.time() - t0, 1))

def shared_items(city, beliefs_list, concls, limit=200, dedupe=False):
    items = []
    for c in concls:
        items += [{d: [o] for d, o in x['reason'].items()} for x in r.reasons(city, c, [], {}, limit)['reasons']]
    items += [LY.belief_box(b) for b in beliefs_list]
    if not dedupe: return items
    from collections import Counter
    key = lambda b: tuple(sorted((d, tuple(v)) for d, v in b.items()))
    cnt = Counter(key(b) for b in items)
    uniq = [dict((d, list(v)) for d, v in k) for k in cnt]
    return uniq, [cnt[k] for k in cnt]

