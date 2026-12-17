"""Search a city's statements for the best Reason Grid key-figure case: a verdict whose
smallest reasons OVERLAP (a list cannot show that), where a planner frame 'depends',
FAVE's default is few changes from a flip and the smallest concession is small.
    python tools/figures/find_key_case.py stockholm
"""
import json, sys
import numpy as np
sys.path.insert(0, '.')
from api.robustness import model as M, reason as R, decide as D

city = sys.argv[1] if len(sys.argv) > 1 else 'stockholm'
A, B = M.CFG['frames']['A']['beliefs'], M.CFG['frames']['B']['beliefs']
b = M.baseline(city)
aA, aB = R.admissible_mask(A, {}), R.admissible_mask(B, {})
cands = [{'type': 'prorich'}] + [{'type': t, 'deso': d} for t in ('worst', 'beyond') for d in b['deso']]
rows = []
for c in cands:
    v = M.conclusion_vector(city, c)
    tA, tB = v[aA].mean(), v[aB].mean()
    if not (0 < v.mean() < 1): continue
    if not ((0 < tA < 1) or (0 < tB < 1)): continue           # at least one frame 'depends'
    rs = R.reasons(city, c, [], {}, limit=60)['reasons']
    if not 2 <= len(rs) <= 12: continue
    cover = np.zeros(M.N, int)
    for r in rs:
        m = np.ones(M.N, bool)
        for d, o in r['reason'].items(): m &= M.OPT_IDX[:, M.DECS.index(d)] == M.DEC[d].index(o)
        cover += m
    overlap = (cover >= 2).sum() / max(1, (cover >= 1).sum())
    fl = R.flips(city, c, A, {})
    rows.append(dict(c=c, true=int(v.sum()), tA=round(float(tA), 2), tB=round(float(tB), 2), n_reasons=len(rs),
                     overlap=round(float(overlap), 2), flip=fl.get('n_changes'),
                     reasons=[r['reason'] for r in rs[:4]]))
def score(r):   # depends for both > one; overlap; short flip; few reasons
    dep = (0 < r['tA'] < 1) + (0 < r['tB'] < 1)
    return dep * 2 + r['overlap'] * 3 + (1.5 if r['flip'] == 1 else 0.7 if r['flip'] == 2 else 0) - 0.1 * r['n_reasons']
rows.sort(key=score, reverse=True)
for r in rows[:8]:
    cs = D.concession(city, r['c'], A, {})
    r['concede_A'] = None if cs.get('already') or cs.get('impossible') else [(x['decision'], x['option']) for x in cs['options'][0]['removed']]
    print(json.dumps(r))
