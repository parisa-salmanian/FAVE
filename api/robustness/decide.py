"""Decision support on top of the reasoner (ASP via clingo).

concession(): the smallest set of options a person must give up so that a conclusion becomes
              CERTAIN for them (their belief box shrinks until it lies inside the 'true' region).
agenda():     for every conclusion two people disagree on, which decisions the council must
              agree on, ordered so each step settles as many disputes as possible.
"""
import itertools, clingo, numpy as np
from . import reason as r
from .reason import q, BASE, ADMISSIBLE, DECS, DEC, OPT_IDX, ctx_facts

def _solve_opt(program, args=()):
    ctl = clingo.Control(['--warn=none', '--opt-mode=optN', '--models=0'] + list(args))
    ctl.add('base', [], program); ctl.ground([('base', [])])
    out = []
    ctl.solve(on_model=lambda m: out.append((list(m.cost), [str(a) for a in m.symbols(shown=True)], m.optimality_proven)))
    return [syms for cost, syms, opt in out if opt] or ([out[-1][1]] if out else [])

CONCEDE = '''
inbox(D,O) :- adm(S), choice(S,D,O).
{ keep(D,O) } :- inbox(D,O).
hask(D) :- keep(D,_).
:- inbox(D,_), not hask(D).
out(S) :- adm(S), choice(S,D,O), not keep(D,O).
:- adm(S), not out(S), not holds(S).
#minimize { 1@2,D,O : inbox(D,O), not keep(D,O) }.
#maximize { 1@1,S : adm(S), not out(S) }.
#show keep/2.
'''

def concession(city, concl, beliefs, pins=None, limit=3):
    """Smallest give-up (options removed from the person's box) that makes `concl` certain."""
    v = r.conclusion_vector(city, concl); adm = r.admissible_mask(beliefs, pins)
    if not adm.any(): return dict(error='beliefs contradict each other')
    if (v | ~adm).all(): return dict(already=True, removed=[], kept_versions=int(adm.sum()))
    if not (v & adm).any(): return dict(impossible=True)
    facts = '\n'.join(f'holds({i}).' for i in np.nonzero(v)[0])
    ms = _solve_opt(BASE + ctx_facts(beliefs, pins) + ADMISSIBLE + facts + CONCEDE)
    box = {d: sorted({DEC[d][k] for k in OPT_IDX[adm][:, j]}, key=DEC[d].index) for j, d in enumerate(DECS)}
    out = []
    for m in ms[:limit]:
        keep = {}
        for a in m:
            d, o = [x.strip('"') for x in a[5:-1].split('","')]; keep.setdefault(d, []).append(o)
        keep = {d: sorted(v_, key=DEC[d].index) for d, v_ in keep.items()}
        removed = [(d, o) for d in DECS for o in box[d] if o not in keep.get(d, [])]
        mask = adm.copy()
        for j, d in enumerate(DECS): mask &= np.isin(OPT_IDX[:, j], [DEC[d].index(o) for o in keep[d]])
        # which extra belief would express this concession in value terms?
        as_beliefs = [b for b, B in r.BELIEFS.items() if b not in beliefs and B['restrict'] and
                      all(set(keep[d]) <= set(B['restrict'][d]) for d in B['restrict'])
                      and any(set(box[d]) - set(B['restrict'][d]) for d in B['restrict'])]
        out.append(dict(keep=keep, removed=[dict(decision=d, option=o) for d, o in removed],
                        kept_versions=int(mask.sum()), of=int(adm.sum()), as_beliefs=as_beliefs))
    return dict(already=False, options=out, box=box)

def _diff_masks(v, adm):
    P = OPT_IDX[v & adm]; Q = OPT_IDX[~v & adm]
    if not len(P) or not len(Q): return set()
    pw = 1 << np.arange(len(DECS)); masks = set()
    for chunk in np.array_split(P, max(1, len(P) // 200)):
        masks.update(np.unique((chunk[:, None, :] != Q[None, :, :]) @ pw).tolist())
    return masks

def agenda(city, beliefsA, beliefsB, pins=None):
    """Council agenda.  A DISPUTE is an area whose shortlist status differs between A and B
    (certainly worst-served for one, not for the other), or the rich/poor verdict if their
    verdicts differ.  A VOTE fixes one decision to one option that BOTH people's beliefs allow.
    Greedy: each step picks the vote that resolves the most disputes (ties: keeps more versions).
    Decisions whose allowed options do not overlap are VALUE CLASHES: no vote can settle them;
    only a concession can (see concession())."""
    cd = r.city_data(city); mem, pr, deso = cd['mem'], cd['prorich'], cd['deso']
    aA, aB = r.admissible_mask(beliefsA, pins), r.admissible_mask(beliefsB, pins)
    if not aA.any() or not aB.any(): return dict(error='a belief set is contradictory')
    def state(mA, mB):
        cA, cB = mem[mA].all(0), mem[mB].all(0)
        vA = 'rich' if pr[mA].all() else 'poor' if not pr[mA].any() else 'open'
        vB = 'rich' if pr[mB].all() else 'poor' if not pr[mB].any() else 'open'
        return cA, cB, vA, vB
    cA, cB, vA, vB = state(aA, aB)
    disp = np.nonzero(cA != cB)[0]
    verdict_dispute = vA != vB
    n = len(disp) + int(verdict_dispute)
    def resolved(mA, mB):
        a, b, va, vb = state(mA, mB)
        return int((a[disp] == b[disp]).sum()) + int(verdict_dispute and va == vb)
    boxA = {d: set(OPT_IDX[aA][:, j]) for j, d in enumerate(DECS)}
    boxB = {d: set(OPT_IDX[aB][:, j]) for j, d in enumerate(DECS)}
    clashes = [dict(decision=d, A=[DEC[d][k] for k in sorted(boxA[d])], B=[DEC[d][k] for k in sorted(boxB[d])])
               for d in DECS if not boxA[d] & boxB[d]]
    votable = [(d, k) for d in DECS for k in sorted(boxA[d] & boxB[d]) if len(boxA[d] | boxB[d]) > 1]
    mA, mB, steps, used = aA.copy(), aB.copy(), [], set()
    cur = resolved(mA, mB)
    while True:
        best = None
        for d, k in votable:
            if d in used: continue
            j = DECS.index(d); nA = mA & (OPT_IDX[:, j] == k); nB = mB & (OPT_IDX[:, j] == k)
            sc = (resolved(nA, nB), int(nA.sum() + nB.sum()))
            if best is None or sc > best[0]: best = (sc, d, k, nA, nB)
        if best is None or best[0][0] <= cur: break
        (cur, _), d, k, mA, mB = best[0], best[1], best[2], best[3], best[4]
        used.add(d); steps.append(dict(decision=d, option=DEC[d][k], resolved=cur,
                                        versions_A=int(mA.sum()), versions_B=int(mB.sum())))
    a, b, va, vb = state(mA, mB)
    left = [deso[i] for i in disp if a[i] != b[i]]
    return dict(n_disputes=n, verdict=dict(A=vA, B=vB), verdict_dispute=verdict_dispute,
                n_area_disputes=len(disp), resolved_before=resolved(aA, aB), steps=steps,
                clashes=clashes, unresolved_areas=left,
                unresolved_verdict=bool(verdict_dispute and va != vb),
                n_both=int((cA & cB).sum()))
