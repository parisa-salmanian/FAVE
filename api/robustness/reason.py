"""ASP reasoning over the verdict multiverse (clingo).

The knowledge graph's belief -> permitted-option links become ASP facts; the
multiverse (specs, their choices and verdicts) becomes ASP facts; each question
is a small logic program:

  status    cautious / brave reasoning: which conclusions are GUARANTEED (true in every
            admissible spec), POSSIBLE (some) or EXCLUDED (none) under the chosen beliefs
  reasons   all subset-minimal sufficient reasons (prime implicants over analysis choices)
  flips     cardinality-minimal changes to a reference spec that reverse a conclusion
  debate    all subset-minimal sets of decisions whose settlement fixes the conclusion
            (minimal hitting sets of pos/neg difference sets)
  conflicts all subset-minimal jointly inconsistent belief sets

Every function has a brute-force twin in selftest() used to check the ASP answers.
"""
import json, time, itertools, numpy as np
import clingo

from . import model
from .model import SPECS, DEC, DECS, N, FAVE_DEFAULT, OPT_IDX, CFG, conclusion_vector

# ---- belief layer (config.json: belief -> permitted options) ----
def _usable_beliefs():
    out = {}
    for k, v in CFG['beliefs'].items():
        r = {d: [o for o in opts if o in DEC.get(d, [])] for d, opts in v['restrict'].items()}
        if all(r.values()): out[k] = dict(v, restrict=r)      # skip beliefs whose options are switched off
    return out
BELIEFS = _usable_beliefs()

def q(x):  # ASP-safe constant
    return '"' + str(x) + '"'

BASE_FACTS = []
for d in DECS:
    for o in DEC[d]:
        BASE_FACTS.append(f'opt({q(d)},{q(o)}).')
for i, s in enumerate(SPECS):
    for d in DECS:
        BASE_FACTS.append(f'choice({i},{q(d)},{q(s[d])}).')
for b, v in BELIEFS.items():
    for d, opts in v['restrict'].items():
        BASE_FACTS.append(f'restricts({q(b)},{q(d)}).')
        for o in opts:
            BASE_FACTS.append(f'permits({q(b)},{q(d)},{q(o)}).')
BASE = '\n'.join(BASE_FACTS)

ADMISSIBLE = '''
spec(S) :- choice(S,_,_).
viol(S) :- spec(S), on(B), restricts(B,D), choice(S,D,O), not permits(B,D,O).
viol(S) :- spec(S), pin(D,O), choice(S,D,O2), O != O2.
adm(S)  :- spec(S), not viol(S).
'''

def city_data(city):
    return model.baseline(city)

def ctx_facts(beliefs, pins):
    return '\n'.join([f'on({q(b)}).' for b in beliefs] + [f'pin({q(d)},{q(o)}).' for d, o in (pins or {}).items()])

def solve(program, args=(), on_model=None, max_models=0):
    ctl = clingo.Control(['--warn=none', f'--models={max_models}'] + list(args))
    ctl.add('base', [], program)
    ctl.ground([('base', [])])
    models = []
    ctl.solve(on_model=lambda m: models.append([str(a) for a in m.symbols(shown=True)]))
    return models

def admissible_mask(beliefs, pins):
    m = solve(BASE + ctx_facts(beliefs, pins) + ADMISSIBLE + '#show adm/1.', max_models=1)[0]
    mask = np.zeros(N, bool)
    for a in m: mask[int(a[4:-1])] = True
    return mask

# ---------- 1. status: cautious / brave reasoning ----------
def status(city, beliefs, pins):
    t = time.time(); cd = city_data(city)
    adm = admissible_mask(beliefs, pins)
    out = dict(n_adm=int(adm.sum()), n_total=N)
    if not adm.any():
        out['conflicts'] = conflicts(beliefs, pins)
        out['ms'] = round(1000 * (time.time() - t)); return out
    # cautious (in every admissible model) / brave (in some): with the verdict facts as an
    # extension of the multiverse program.
    facts = [f'w({i},{j}).' for i, j in zip(*np.nonzero(cd['mem'] & adm[:, None]))]
    facts += [f'r({i}).' for i in np.nonzero(cd['prorich'] & adm)[0]]
    prog = BASE + ctx_facts(beliefs, pins) + ADMISSIBLE + '\n'.join(facts) + f'''
d(0..{len(cd['deso']) - 1}).
possible(J)   :- d(J), adm(S), w(S,J).
notall(J)     :- d(J), adm(S), not w(S,J).
guaranteed(J) :- d(J), possible(J), not notall(J).
rich_possible :- adm(S), r(S).
poor_possible :- adm(S), not r(S).
#show guaranteed/1. #show possible/1. #show rich_possible/0. #show poor_possible/0.
'''
    m = solve(prog, max_models=1)[0]
    g = sorted(int(a[11:-1]) for a in m if a.startswith('guaranteed('))
    p = sorted(int(a[9:-1]) for a in m if a.startswith('possible('))
    out.update(guaranteed=[cd['deso'][j] for j in g],
               possible=[cd['deso'][j] for j in p if j not in set(g)],
               n_never=len(cd['deso']) - len(p),
               rich='rich_possible' in m, poor='poor_possible' in m,
               ms=round(1000 * (time.time() - t)))
    return out

# ---------- 2. minimal sufficient reasons (prime implicants over analysis choices) ----------
REASONS = '''
{ fix(D,O) : opt(D,O) } <= 1 :- opt(D,_).
fixed(D) :- fix(D,_).
incons(S) :- adm(S), fix(D,O), choice(S,D,O2), O != O2.
cons(S)   :- adm(S), not incons(S).
:- cons(S), not holds(S).            % sufficient: every consistent admissible spec satisfies it
some :- cons(S).  :- not some.       % and the reason is satisfiable
#heuristic fix(D,O). [1,false]
#show fix/2.
'''
def reasons(city, concl, beliefs, pins, limit=40):
    v = conclusion_vector(city, concl); adm = admissible_mask(beliefs, pins)
    if not (v & adm).any(): return dict(impossible=True, reasons=[])
    facts = '\n'.join(f'holds({i}).' for i in np.nonzero(v)[0])
    ms = solve(BASE + ctx_facts(beliefs, pins) + ADMISSIBLE + facts + REASONS,
               args=['--heuristic=Domain', '--enum-mode=domRec'], max_models=limit)
    out = []
    for m in ms:
        r = {}
        for a in m:
            d, o = [x.strip('"') for x in a[4:-1].split('","')]; r[d] = o
        cov = adm.copy()
        for d, o in r.items(): cov &= OPT_IDX[:, DECS.index(d)] == DEC[d].index(o)
        out.append(dict(reason=r, covers=int(cov.sum()), share_of_true=round(float(cov.sum() / (v & adm).sum()), 3)))
    out.sort(key=lambda x: (len(x['reason']), -x['covers']))
    return dict(guaranteed=bool((v | ~adm).all()), reasons=out, truncated=len(ms) >= limit)

def reasons_context(city, concl, beliefs, pins, limit=40):
    """Reasons over ALL versions (no beliefs), each row tagged with how many versions that fit
    the beliefs it covers. Shown when the conclusion is already certain / impossible under the
    beliefs, so the table explains WHY (the beliefs keep you inside the rows, or outside them)."""
    R = reasons(city, concl, [], pins, limit)
    adm = admissible_mask(beliefs, pins)
    for r in R['reasons']:
        cov = adm.copy()
        for d, o in r['reason'].items(): cov &= OPT_IDX[:, DECS.index(d)] == DEC[d].index(o)
        r['in_beliefs'] = int(cov.sum())
    R['reasons'].sort(key=lambda x: (-x['in_beliefs'], len(x['reason']), -x['covers']))
    return R

def debate_joint(city, concl, beliefsA, beliefsB, pins):
    """What two people must agree on: settle the conclusion over the union of both
    admissible sets, so whatever else each of them picks, they get the same answer."""
    adm = admissible_mask(beliefsA, pins) | admissible_mask(beliefsB, pins)
    return debate(city, concl, None, pins, adm=adm)

# ---------- 3. minimal flips from a reference spec ----------
def flips(city, concl, beliefs, pins, ref=None, limit=8):
    ref = ref or FAVE_DEFAULT
    v = conclusion_vector(city, concl); adm = admissible_mask(beliefs, pins)
    ri = next(i for i, s in enumerate(SPECS) if all(s[d] == ref[d] for d in DECS))
    holds_ref = bool(v[ri])
    target = ~v if holds_ref else v                       # flip = reach the opposite verdict
    if not (target & adm).any(): return dict(ref_holds=holds_ref, flips=[], unflippable=True)
    facts = '\n'.join(f'tgt({i}).' for i in np.nonzero(target)[0]) + '\n' + \
            '\n'.join(f'ref({q(d)},{q(ref[d])}).' for d in DECS)
    prog = BASE + ctx_facts(beliefs, pins) + ADMISSIBLE + facts + '''
{ pick(S) : adm(S), tgt(S) } = 1.
chg(D,O) :- pick(S), choice(S,D,O), ref(D,O2), O != O2.
#minimize { 1,D : chg(D,_) }.
#show chg/2.
'''
    ms = solve(prog, args=['--opt-mode=optN'], max_models=0)
    best = {}
    for m in ms:   # optN reports improving models first; keep the optimal ones (smallest)
        key = tuple(sorted(a for a in m))
        best[key] = m
    if not best: return dict(ref_holds=holds_ref, flips=[])
    kmin = min(len(k) for k in best)
    out = []
    for key in sorted(best):
        if len(key) != kmin: continue
        ch = {}
        for a in key:
            d, o = [x.strip('"') for x in a[4:-1].split('","')]; ch[d] = dict(frm=ref[d], to=o)
        out.append(ch)
    return dict(ref_holds=holds_ref, n_changes=kmin, flips=out[:limit], n_alternatives=len(out))

# ---------- 4. debate sets: minimal decisions whose settlement fixes the conclusion ----------
def debate(city, concl, beliefs, pins, limit=20, adm=None):
    v = conclusion_vector(city, concl)
    if adm is None: adm = admissible_mask(beliefs, pins)
    P = OPT_IDX[v & adm]; Q = OPT_IDX[~v & adm]
    if not len(P) or not len(Q): return dict(settled=True, sets=[[]])
    # distinct difference sets (as bitmasks over decisions) between true and false specs
    pw = (1 << np.arange(len(DECS)))
    masks = set()
    for chunk in np.array_split(P, max(1, len(P) // 200)):
        diff = (chunk[:, None, :] != Q[None, :, :]) @ pw
        masks.update(np.unique(diff).tolist())
    facts = []
    for k, mk in enumerate(sorted(masks)):
        for j, d in enumerate(DECS):
            if mk >> j & 1: facts.append(f'mem({k},{q(d)}).')
        facts.append(f'ds({k}).')
    prog = '\n'.join(facts) + f'''
dec({';'.join(q(d) for d in DECS)}).
{{ agree(D) : dec(D) }}.
hit(K) :- ds(K), mem(K,D), agree(D).
:- ds(K), not hit(K).
#heuristic agree(D). [1,false]
#show agree/1.
'''
    ms = solve(prog, args=['--heuristic=Domain', '--enum-mode=domRec'], max_models=limit)
    sets = sorted(([a[7:-2] for a in m] for m in ms), key=len)
    return dict(settled=False, sets=sets, n_diffsets=len(masks))

# ---------- 5. minimal conflicting belief sets ----------
def conflicts(beliefs, pins):
    prog = BASE + '\n'.join(f'cand({q(b)}).' for b in beliefs) + \
        '\n'.join(f'pin({q(d)},{q(o)}).' for d, o in (pins or {}).items()) + '''
{ on(B) : cand(B) }.
spec(S) :- choice(S,_,_).
viol(S) :- spec(S), on(B), restricts(B,D), choice(S,D,O), not permits(B,D,O).
viol(S) :- spec(S), pin(D,O), choice(S,D,O2), O != O2.
:- spec(S), not viol(S).           % the chosen beliefs leave no admissible spec
#heuristic on(B). [1,false]
#show on/1.
'''
    ms = solve(prog, args=['--heuristic=Domain', '--enum-mode=domRec'], max_models=20)
    return sorted([sorted(a[4:-2] for a in m) for m in ms], key=len)


# ---------- 6. belief-level reasons: which beliefs make the conclusion certain? ----------
def belief_reasons(city, concl, pins=None, limit=20):
    """All subset-minimal sets of beliefs under which the conclusion is GUARANTEED
    (true in every admissible spec, and at least one spec is admissible)."""
    v = conclusion_vector(city, concl)
    facts = '\n'.join(f'holds({i}).' for i in np.nonzero(v)[0])
    prog = BASE + facts + '\n'.join(f'cand({q(b)}).' for b in BELIEFS) + \
        '\n'.join(f'pin({q(d)},{q(o)}).' for d, o in (pins or {}).items()) + ADMISSIBLE + '''
{ on(B) : cand(B) }.
:- adm(S), not holds(S).
some :- adm(S).  :- not some.
#heuristic on(B). [1,false]
#show on/1.
'''
    ms = solve(prog, args=['--heuristic=Domain', '--enum-mode=domRec'], max_models=limit)
    out = []
    for m in ms:
        bs = sorted(a[4:-2] for a in m)
        out.append(dict(beliefs=bs, n_adm=int(admissible_mask(bs, pins).sum())))
    return sorted(out, key=lambda x: (len(x['beliefs']), -x['n_adm']))

# ---------- brute-force twins (for verification) ----------
def _adm_bf(beliefs, pins):
    m = np.ones(N, bool)
    for b in beliefs:
        for d, opts in BELIEFS[b]['restrict'].items():
            m &= np.isin(np.array([s[d] for s in SPECS]), opts)
    for d, o in (pins or {}).items():
        m &= np.array([s[d] == o for s in SPECS])
    return m

def _reasons_bf(v, adm):
    out = []
    ranges = [[None] + list(range(len(DEC[d]))) for d in DECS]
    for combo in itertools.product(*ranges):
        c = adm.copy()
        for j, o in enumerate(combo):
            if o is not None: c &= OPT_IDX[:, j] == o
        if c.any() and v[c].all(): out.append({DECS[j]: DEC[DECS[j]][o] for j, o in enumerate(combo) if o is not None})
    minimal = [r for r in out if not any(set(o2.items()) < set(r.items()) for o2 in out)]
    return minimal

def selftest(city='stockholm'):
    cd = city_data(city); rng = np.random.default_rng(0)
    cases = [(['prioritarian', 'car_free'], {}), (['egalitarian'], {'mode': 'walking'}), ([], {})]
    for beliefs, pins in cases:
        a1, a2 = admissible_mask(beliefs, pins), _adm_bf(beliefs, pins)
        assert (a1 == a2).all(), 'admissible mismatch'
        for j, typ in zip(rng.choice(len(cd['deso']), 4, replace=False), ['worst', 'worst', 'beyond', 'beyond']):
            concl = dict(type=typ, deso=cd['deso'][j])
            v = conclusion_vector(city, concl)
            asp = sorted(sorted(r['reason'].items()) for r in reasons(city, concl, beliefs, pins, limit=500)['reasons'])
            bf = sorted(sorted(r.items()) for r in _reasons_bf(v, a1))
            assert asp == bf, f'reasons mismatch {concl} {beliefs}'
    # belief-level reasons vs brute force over all belief subsets
    j = int(rng.integers(len(cd['deso']))); concl = dict(type='worst', deso=cd['deso'][j]); v = conclusion_vector(city, concl)
    ok = []
    for r in range(len(BELIEFS) + 1):
        for bs in itertools.combinations(BELIEFS, r):
            a = _adm_bf(list(bs), {})
            if a.any() and v[a].all(): ok.append(set(bs))
    bf = sorted(sorted(x) for x in ok if not any(y < x for y in ok))
    asp = sorted(r['beliefs'] for r in belief_reasons(city, concl, limit=500))
    assert asp == bf, f'belief reasons mismatch {asp} {bf}'
    print('selftest OK: admissibility + minimal reasons + belief reasons match brute force')

if __name__ == '__main__':  # python -m api.robustness.reason [city]
    import sys
    c = sys.argv[1] if len(sys.argv) > 1 else 'stockholm'
    t = time.time(); selftest(c); print('selftest s', round(time.time() - t, 1))
    print(json.dumps(status(c, ['prioritarian', 'car_free'], {}), indent=0)[:400])
    concl = dict(type='prorich')
    for fn in (reasons, flips, debate):
        t = time.time(); r = fn(c, concl, [], {}); print(fn.__name__, round(time.time() - t, 2), 's', json.dumps(r)[:500])
    print('conflicts', conflicts(['egalitarian', 'prioritarian', 'places', 'persons', 'car_free'], {}))
