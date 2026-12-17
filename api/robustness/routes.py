"""/robustness/* endpoints: the Reason Grid (verdict multiverse) inside FAVE.

All computation is local (numpy + clingo); no external calls.  Request body fields:
  city      city key
  concl     {type: worst|beyond|prorich|whatif, deso?, scenario?, polarity?}
  beliefs   belief keys of person/planner A       beliefsB  ... of B (optional)
  pins      {decision: option} fixed by the user  ref       {decision: option} = FAVE's current setting
"""
import json, time, traceback
from typing import Any, Dict
from fastapi import APIRouter, Body, HTTPException

from . import model, reason, layout, decide, grid_asp, actassume

router = APIRouter(prefix='/robustness', tags=['robustness'])
CFG = model.CFG
_GRID_CACHE: Dict[Any, Any] = {}


def _ctx(req):
    city = req.get('city')
    if city not in CFG['cities']:
        raise HTTPException(400, f'unknown city {city!r}')
    return city, req.get('beliefs') or [], req.get('pins') or {}


def _ref(req):
    ref = req.get('ref') or {}
    out = dict(model.FAVE_DEFAULT)
    for d, o in ref.items():
        if d in model.DEC and str(o) in model.DEC[d]: out[d] = str(o)
    return out


def _wrap(fn):
    t = time.time()
    try:
        out = fn()
    except HTTPException:
        raise
    except (ValueError, FileNotFoundError) as e:
        raise HTTPException(400, str(e))
    except Exception as e:                      # keep the panel usable; log the trace
        traceback.print_exc(); raise HTTPException(500, str(e))
    out['ms_total'] = round(1000 * (time.time() - t))
    return out


@router.get('/meta')
def meta():
    return dict(decisions=model.DEC, decision_labels=CFG['decision_labels'], option_labels=CFG['option_labels'],
                beliefs=reason.BELIEFS, frames={k: v for k, v in CFG['frames'].items() if not k.startswith('_')},
                verdicts={k: {kk: vv for kk, vv in v.items() if not kk.startswith('_')} for k, v in CFG['verdicts'].items()},
                fave_default=model.FAVE_DEFAULT, n_specs=model.N, cities=CFG['cities'],
                bundles=model.BUNDLES, categories=model.CATS,
                frames_placeholder='PLACEHOLDER' in CFG['frames'].get('_doc', ''))


@router.post('/baseline')
def baseline(req: dict = Body(...)):
    """Per-district summary for the chosen beliefs (certain / possible / never) of the two
    district verdicts, plus the city verdict.  First call per city computes all versions."""
    city, beliefs, pins = _ctx(req)
    def run():
        b = model.baseline(city)
        adm = reason.admissible_mask(beliefs, pins)
        rows = []
        for j, d in enumerate(b['deso']):
            w, bt = b['mem'][adm, j], b['beyond'][adm, j]
            rows.append(dict(deso=d, pop=round(float(b['deso_pop'][j])),
                             worst=round(float(w.mean()), 3) if adm.any() else None,
                             beyond=round(float(bt.mean()), 3) if adm.any() else None))
        pr = b['prorich'][adm]
        return dict(n_adm=int(adm.sum()), n_total=model.N, districts=rows, k_worst=b['k'],
                    prorich=round(float(pr.mean()), 3) if adm.any() else None, compute_s=b['seconds'])
    return _wrap(run)


@router.post('/scenario')
def scenario(req: dict = Body(...)):
    """Register a what-if scenario {added: {cat: [[lon,lat],...]}, removed: {...}} and run
    every version on it.  Returns the scenario key for concl={type:'whatif', scenario:key}."""
    city, _, _ = _ctx(req)
    def run():
        sc = model.scenario(city, req.get('whatif') or {})
        idx = CFG['verdicts']['whatif']['index']
        dflt = model.SPEC_INDEX[tuple(model.FAVE_DEFAULT[d] for d in model.DECS)]
        return dict(scenario=sc['key'], n_true=int(sc['holds'].sum()), n_total=model.N, index=idx,
                    n_added=sc['n_added'], n_removed=sc['n_removed'], compute_s=sc['seconds'],
                    default_before=float(sc['before'][dflt]), default_after=float(sc['after'][dflt]))
    return _wrap(run)


@router.post('/status')
def status(req: dict = Body(...)):
    city, beliefs, pins = _ctx(req)
    return _wrap(lambda: reason.status(city, beliefs, pins))


@router.post('/grid')
def grid(req: dict = Body(...)):
    city, beliefs, pins = _ctx(req)
    c, beliefsB = req['concl'], req.get('beliefsB')
    key = (city, json.dumps(c, sort_keys=True), tuple(sorted(beliefs)), tuple(sorted(beliefsB or [])),
           json.dumps(pins, sort_keys=True))
    def run():
        if key in _GRID_CACHE: return dict(_GRID_CACHE[key])
        L = CFG['layout']
        R = reason.reasons(city, c, [], pins, limit=L['max_reasons'])
        rs = [{d: [o] for d, o in x['reason'].items()} for x in R.get('reasons', [])]
        boxes = [layout.belief_box(beliefs, pins)] + ([layout.belief_box(beliefsB, pins)] if beliefsB is not None else [])
        items = rs + boxes
        w = [1] * len(rs) + [int(L['frame_weight'])] * len(boxes)
        t = time.time(); Lls, cls_ = layout.optimise(items, w=w)
        res = grid_asp.solve(items, float(L['asp_time_limit_s']), weights=w, hint=Lls)
        use_asp = res is not None and layout.cost(res['layout'], items, w) <= cls_
        Lo = res['layout'] if use_asp else Lls
        out = dict(layout=Lo, default_layout=layout.DEFAULT_LAYOUT, frag_opt=layout.cost(Lo, items),
                   frag_default=layout.cost(layout.DEFAULT_LAYOUT, items), frag_ideal=len(items),
                   opt_ms=round(1000 * (time.time() - t)), solver='ASP' if use_asp else 'local search',
                   proven=bool(use_asp and res['proven']), frame_pieces=[layout.fragments(Lo, b) for b in boxes],
                   holds=model.conclusion_vector(city, c).astype(int).tolist(),
                   reasons=R.get('reasons', []), truncated=R.get('truncated', False),
                   boxA=boxes[0], boxB=boxes[1] if len(boxes) > 1 else None)
        _GRID_CACHE[key] = out
        while len(_GRID_CACHE) > 64: _GRID_CACHE.pop(next(iter(_GRID_CACHE)))
        return dict(out)
    return _wrap(run)


@router.post('/explain')
def explain(req: dict = Body(...)):
    """Minimal flips from FAVE's current setting (`ref`) and debate sets, per frame."""
    city, beliefs, pins = _ctx(req)
    c, ref = req['concl'], _ref(req)
    def run():
        def one(bel):
            return dict(flips=reason.flips(city, c, bel, pins, ref=ref), debate=reason.debate(city, c, bel, pins))
        out = dict(A=one(beliefs), ref=ref,
                   belief_reasons=reason.belief_reasons(city, c, pins),
                   belief_reasons_neg=reason.belief_reasons(city, dict(c, polarity=not c.get('polarity', True)), pins))
        if req.get('beliefsB') is not None:
            out['B'] = one(req['beliefsB'])
        return out
    return _wrap(run)


@router.post('/concede')
def concede(req: dict = Body(...)):
    city, beliefs, pins = _ctx(req)
    def run():
        out = dict(A=decide.concession(city, req['concl'], beliefs, pins))
        if req.get('beliefsB') is not None: out['B'] = decide.concession(city, req['concl'], req['beliefsB'], pins)
        return out
    return _wrap(run)


@router.post('/agenda')
def agenda(req: dict = Body(...)):
    city, beliefs, pins = _ctx(req)
    return _wrap(lambda: decide.agenda(city, beliefs, req['beliefsB'], pins))


def _hex_bits(col):
    """bool vector over versions -> hex string (bit i of the bitstring = version i)."""
    import numpy as np
    b = np.packbits(np.asarray(col, bool))          # MSB first per byte
    return b.tobytes().hex()


@router.post('/districts')
def districts(req: dict = Body(...)):
    """Per-district verdict of EVERY version, as hex bitsets (bit i = version i, MSB first),
    for the worst-served and the beyond-target verdicts.  The frontend uses it to colour the
    map for any set of versions (one cell, a reason, a frame) without another round trip."""
    city, _, _ = _ctx(req)
    def run():
        b = model.baseline(city)
        return dict(n=model.N, deso=b['deso'], pop=[round(float(x)) for x in b['deso_pop']],
                    worst=[_hex_bits(b['mem'][:, j]) for j in range(len(b['deso']))],
                    beyond=[_hex_bits(b['beyond'][:, j]) for j in range(len(b['deso']))],
                    prorich=_hex_bits(b['prorich']))
    return _wrap(run)


_SHARED: Dict[Any, Any] = {}

@router.post('/shared_layout')
def shared_layout(req: dict = Body(...)):
    """One grid order for the city verdict + every district that is certainly worst-served for
    A or B, so the picture does not reshuffle when the statement changes (cached per city+frames)."""
    city, beliefs, pins = _ctx(req)
    beliefsB = req.get('beliefsB') or []
    key = (city, tuple(sorted(beliefs)), tuple(sorted(beliefsB)))
    import hashlib
    disk = model.ROOT / 'api_data' / 'robustness' / ('shared_' + hashlib.sha1((json.dumps(key) + json.dumps(model.DEC, sort_keys=True) + json.dumps(CFG.get('population'), sort_keys=True) + json.dumps(CFG.get('target_min'), sort_keys=True)).encode()).hexdigest()[:16] + '.json')
    def run():
        if key in _SHARED: return dict(_SHARED[key])
        if disk.exists():
            _SHARED[key] = json.load(open(disk)); return dict(_SHARED[key])
        sA, sB = reason.status(city, beliefs, {}), reason.status(city, beliefsB, {}) if beliefsB else {'guaranteed': []}
        areas = sorted(set(sA.get('guaranteed', [])) | set(sB.get('guaranteed', [])))
        concls = [{'type': 'prorich'}] + [{'type': 'worst', 'deso': d} for d in areas]
        frames = [beliefs] + ([beliefsB] if beliefsB else [])
        full = grid_asp.shared_items(city, frames, concls, limit=CFG['layout']['max_reasons'])
        items, w = grid_asp.shared_items(city, frames, concls, limit=CFG['layout']['max_reasons'], dedupe=True)
        t = time.time(); ls, _ = layout.optimise(items, restarts=3, w=w)
        res = grid_asp.solve(items, 3 * float(CFG['layout']['asp_time_limit_s']), weights=w, hint=ls)
        L = res['layout'] if res and layout.cost(res['layout'], items, w) <= layout.cost(ls, items, w) else ls
        out = dict(layout=L, n_statements=len(concls), n_items=len(full), frag=layout.cost(L, full),
                   frag_plain=layout.cost(layout.DEFAULT_LAYOUT, full), frag_ideal=len(full),
                   proven=bool(res and res['proven'] and L is res['layout']), seconds=round(time.time() - t, 1))
        _SHARED[key] = out
        disk.parent.mkdir(parents=True, exist_ok=True); json.dump(out, open(disk, 'w'))   # runtime cache (api_data/ is gitignored)
        return dict(out)
    return _wrap(run)


# ---------------- "Act or Assume?" (actassume.py): exact frontier of city actions vs conceded planner statements ----------------
_AA_CACHE: Dict[Any, Any] = {}


@router.get('/actassume/meta')
def actassume_meta(city: str):
    if not actassume.available(city):
        return {'available': False, 'city': city}
    return _wrap(lambda: {'available': True, **actassume.meta(city)})


@router.post('/actassume/frontier')
def actassume_frontier(req: dict = Body(...)):
    city = req.get('city'); frame = req.get('frame', 'all'); K = int(min(10, max(0, req.get('K', 6))))
    keep = req.get('keep') or {}
    key = json.dumps([city, frame, K, keep], sort_keys=True)
    if key not in _AA_CACHE:
        _AA_CACHE[key] = _wrap(lambda: actassume.frontier(city, frame, K, keep))
    return _AA_CACHE[key]


@router.post('/actassume/footprint')
def actassume_footprint(req: dict = Body(...)):
    return _wrap(lambda: actassume.footprint(req.get('city'), req.get('version') or {}, req.get('add') or [], req.get('protect') or []))
