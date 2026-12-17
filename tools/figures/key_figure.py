"""Key figure of the Reason Grid paper: the grid (left) linked to FAVE's map (right).

Everything is computed by the same backend the app uses (api/robustness), so the figure is
reproducible from repo data:
    python tools/figures/key_figure.py                      # Stockholm, district 0180C1710
    python tools/figures/key_figure.py stockholm 0180C1710 out/key_figure
Writes <out>.pdf (vector, for the paper), <out>.png and <out>.json (numbers quoted in the caption).

Panels / callouts
  (a) the smallest reasons are blocks; one reason covers a whole slab, others overlap and leave holes
  (b) planner A's frame: mostly true; the smallest concession (dotted) makes it certain
  (c) planner B's frame: mostly false; certainty would cost B almost everything
  (d) ★ FAVE's default setting and its smallest flip
  (e) the linked map: every district classed certain for both / only A / only B / possible / never,
      the checked district outlined
"""
import json, sys
from pathlib import Path
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle, Polygon
from matplotlib.collections import PatchCollection

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from api.robustness import model as M, reason as R, decide as D, layout as LY, routes as RT   # noqa: E402

args = [a for a in sys.argv[1:] if not a.startswith('--')]
city = args[0] if len(args) > 0 else 'stockholm'
deso = args[1] if len(args) > 1 else '0180C1710'
out = Path(args[2]) if len(args) > 2 else ROOT / 'api_data' / 'figures' / f'key_figure_{city}_{deso}'
out.parent.mkdir(parents=True, exist_ok=True)

CFG = M.CFG
A, B = CFG['frames']['A']['beliefs'], CFG['frames']['B']['beliefs']
concl = {'type': 'worst', 'deso': deso}
DEC_COLOR = {'need': '#d946ef', 'measure': '#2563eb', 'mode': '#059669', 'bundle': '#d97706', 'unit': '#64748b', 'weights': '#94a3b8'}
PA, PB, TRUE, FALSE, INK = '#2563eb', '#d946ef', '#c2410c', '#e3e7ec', '#1b2430'
lab = lambda d, o: CFG['option_labels'].get(o, o)
dlab = lambda d: CFG['decision_labels'].get(d, d)

# ---------------- data (same calls as the app) ----------------
v = M.conclusion_vector(city, concl)
reasons = R.reasons(city, concl, [], {}, limit=200)['reasons']
boxA, boxB = LY.belief_box(A), LY.belief_box(B)
admA, admB = R.admissible_mask(A, {}), R.admissible_mask(B, {})
conA, conB = D.concession(city, concl, A, {}), D.concession(city, concl, B, {})
flipA = R.flips(city, concl, A, {})
SHARED = '--shared' in sys.argv
L = (RT.shared_layout(dict(city=city, beliefs=A, beliefsB=B, pins={}))['layout'] if SHARED     # one layout for all statements
     else RT.grid(dict(city=city, concl=concl, beliefs=A, beliefsB=B))['layout'])           # best layout for this statement
SPECS = M.SPECS
fave = M.SPEC_INDEX[tuple(M.FAVE_DEFAULT[d] for d in M.DECS)]

# ---------------- grid geometry ----------------
prod = lambda ds: int(np.prod([len(L['levels'][d]) for d in ds])) if ds else 1
nx, ny = prod(L['X']), prod(L['Y'])
def pos(sp):
    x = y = 0
    for d in L['X']: x = x * len(L['levels'][d]) + L['levels'][d].index(sp[d])
    for d in L['Y']: y = y * len(L['levels'][d]) + L['levels'][d].index(sp[d])
    return x, y
def runs(order, box):
    n = prod(order); out_, start = [], -1
    for i in range(n + 1):
        inside = i < n
        if inside:
            r = i
            for d in reversed(order):
                m = len(L['levels'][d]); o = L['levels'][d][r % m]; r //= m
                if d in box and o not in box[d]: inside = False; break
        if inside and start < 0: start = i
        if not inside and start >= 0: out_.append((start, i)); start = -1
    return out_
rects = lambda box: [(a, b) for a in runs(L['X'], box) for b in runs(L['Y'], box)]
in_box = lambda sp, box: all(sp[d] in o for d, o in box.items())

# ---------------- figure ----------------
import matplotlib.patheffects as pe
plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 6.5})
fig = plt.figure(figsize=(7.16, 3.3))            # IEEE VIS full text width
gx = fig.add_axes([0.0, 0.0, 0.66, 1.0]); gm = fig.add_axes([0.685, 0.12, 0.315, 0.78])
for ax in (gx, gm): ax.set_axis_off()
SHORT = {'daily': 'd', 'all': 'a', 'essential': 'e', 'building': 'b', 'log_pop': 'l', 'resident': 'r', 'equal': 'e', 'priority': 'p',
         'cum_t0.75': '≤¾', 'cum_t1': '≤1', 'cum_t1.5': '≤1½', 'time_mean': 'avg', 'time_worst': 'max', 'gravity_k0.5': 'g½', 'gravity_k1': 'g1', 'gravity_k2': 'g2',
         'walking': 'walk', 'driving': 'car', 'transit': 'PT', 'cycling': 'cycle'}
band_h = {d: 1.6 for d in L['X']}; band_w = {d: (5.2 if prod(L['Y'][k + 1:]) >= 3 else 1.6) for k, d in enumerate(L['Y'])}
top = sum(band_h.values()) + 0.3; left = sum(band_w.values()) + 0.3
def label(d, o, span, horiz=True):
    t = lab(d, o)
    return t if len(t) * 0.75 <= span else SHORT.get(o, t[:1])
yy = 0
for k, d in enumerate(L['X']):
    span = prod(L['X'][k + 1:]); reps = prod(L['X'][:k]); m = len(L['levels'][d])
    for r in range(reps):
        for j, o in enumerate(L['levels'][d]):
            x0 = left + (r * m + j) * span
            gx.add_patch(Rectangle((x0, yy), span - .08, band_h[d] - .1, color=DEC_COLOR[d], alpha=.15 + .45 * j / max(1, m - 1), lw=0))
            gx.text(x0 + span / 2, yy + band_h[d] / 2, label(d, o, span), ha='center', va='center', fontsize=5.2 if span >= 6 else 4.0)
    gx.text(left + nx + .5, yy + band_h[d] / 2, dlab(d), color=DEC_COLOR[d], va='center', fontsize=5.8, fontweight='bold')
    yy += band_h[d]
xx = 0
for k, d in enumerate(L['Y']):
    span = prod(L['Y'][k + 1:]); reps = prod(L['Y'][:k]); m = len(L['levels'][d])
    for r in range(reps):
        for j, o in enumerate(L['levels'][d]):
            y0 = top + (r * m + j) * span
            gx.add_patch(Rectangle((xx, y0), band_w[d] - .1, span - .08, color=DEC_COLOR[d], alpha=.15 + .45 * j / max(1, m - 1), lw=0))
            gx.text(xx + band_w[d] / 2, y0 + span / 2, label(d, o, band_w[d]), ha='center', va='center', fontsize=5.2 if span >= 3 else 4.2)
    gx.text(xx + band_w[d] / 2, top - .3, dlab(d), color=DEC_COLOR[d], ha='center', va='bottom', rotation=90, fontsize=5.8, fontweight='bold')
    xx += band_w[d]
cells = {}
for i, sp in enumerate(SPECS):
    x, y = pos(sp); fo = 1.0 if (in_box(sp, boxA) or in_box(sp, boxB)) else 0.25
    cells.setdefault((bool(v[i]), fo), []).append(Rectangle((left + x + .05, top + y + .05), .9, .9))
for (t, fo), ps in cells.items():
    gx.add_collection(PatchCollection(ps, facecolor=TRUE if t else FALSE, edgecolor='none', alpha=fo * (.95 if t else .9)))
sx, sy = prod(L['X'][1:]), prod(L['Y'][1:])
for i in range(sx, nx, sx): gx.plot([left + i, left + i], [top, top + ny], color='white', lw=1.3, zorder=2)
for i in range(sy, ny, sy): gx.plot([left, left + nx], [top + i, top + i], color='white', lw=1.3, zorder=2)
def frame(box, color, lw, ls='-', z=3):
    rr = rects(box)
    for (a0, a1), (b0, b1) in rr:
        gx.add_patch(Rectangle((left + a0, top + b0), a1 - a0, b1 - b0, fill=False, ec=color, lw=lw, ls=ls, zorder=z))
    return rr
SHOW = [0] + [k for k, r in enumerate(reasons[1:], 1) if all(d in L['Y'] or d == 'need' for d in r['reason'])][:1]
NR = len(SHOW); first = {}
for k in SHOW:
    box = {d: [o] for d, o in reasons[k]['reason'].items()}
    frame(box, 'white', 2.0, z=4); first[k] = frame(box, INK, .8, z=5)[0]
    (a0, _), (b0, _) = first[k]
    gx.text(left + a0 + .35, top + b0 + .35, str(k + 1), fontsize=4.6, color='white', fontweight='bold', ha='left', va='top', zorder=6,
            bbox=dict(boxstyle='round,pad=0.12', fc=INK, ec='none'))
fA = frame(boxA, PA, 1.3, z=6); fB = frame(boxB, PB, 1.3, (0, (3, 1.5)), z=6)
if '--concession' in sys.argv and not (conA.get('already') or conA.get('impossible')):   # optional: what A gives up, hatched
    keep = conA['options'][0]['keep']
    gone = [Rectangle((left + pos(sp)[0], top + pos(sp)[1]), 1, 1) for sp in SPECS if in_box(sp, boxA) and not in_box(sp, keep)]
    gx.add_collection(PatchCollection(gone, facecolor='none', edgecolor=PA, hatch='/////', lw=0, zorder=6, alpha=.9))
fx, fy = pos(SPECS[fave])
gx.text(left + fx + .5, top + fy + .55, '★', ha='center', va='center', fontsize=8, color=INK, zorder=8,
        path_effects=[pe.withStroke(linewidth=1.6, foreground='white')])
def callout(x, y, t, dx=0, dy=0):
    gx.annotate(t, (x, y), (x + dx, y + dy), fontsize=6.5, fontweight='bold', color=INK, ha='center', va='center', zorder=9,
                bbox=dict(boxstyle='circle,pad=0.15', fc='white', ec=INK, lw=.6),
                arrowprops=dict(arrowstyle='-', lw=.6, color=INK) if (dx or dy) else None)
(a0, a1), (b0, b1) = first[0]; callout(left + (a0 + a1) / 2, top + b1, 'a', 0, 1.6)
(a0, a1), (b0, b1) = fA[0]; callout(left + a1, top + b0, 'b', 1.8, -1.2)
(a0, a1), (b0, b1) = fB[0]; callout(left + a0, top + b1, 'c', -1.2, 2.0)
callout(left + fx + .5, top + fy + .5, 'd', 2.2, 2.2)
import textwrap
used = [d for d in L['X'] + L['Y'] if d != 'mode' and any(label(d, o, (prod(L['X'][L['X'].index(d) + 1:]) if d in L['X'] else band_w[d])) != lab(d, o) for o in L['levels'][d])]
key = '.  '.join(f"{dlab(d)}: " + ', '.join(f"{SHORT[o]} {lab(d, o)}" for o in L['levels'][d]) for d in used) + '.'
from matplotlib.lines import Line2D
handles = [Rectangle((0, 0), 1, 1, fc=TRUE, alpha=.95), Rectangle((0, 0), 1, 1, fc=FALSE), Rectangle((0, 0), 1, 1, fc=TRUE, alpha=.25),
           Rectangle((0, 0), 1, 1, fill=False, ec=INK, lw=.8), Rectangle((0, 0), 1, 1, fill=False, ec=PA, lw=1.3),
           Rectangle((0, 0), 1, 1, fill=False, ec=PB, lw=1.3, ls=(0, (3, 1.5))), Line2D([], [], marker='*', color=INK, ls='', ms=6)]
gx.legend(handles, ['verdict true', 'false', 'outside both frames (faded)', 'smallest reason', 'planner A accepts', 'planner B accepts', "FAVE's default"],
          loc='upper left', bbox_to_anchor=(0.0, top + ny + 3.1), bbox_transform=gx.transData, ncol=7, fontsize=4.8, frameon=False, handlelength=1.2, columnspacing=.9, handletextpad=.4)
gx.text(0, top + ny + 6.0, '\n'.join(textwrap.wrap(key, 150)), fontsize=4.6, va='top', color='#5d6b7c', linespacing=1.3)
gx.set_xlim(-0.2, left + nx + 10.5); gx.set_ylim(top + ny + 10.0, -0.4); gx.set_aspect('equal')

# ---------------- linked map ----------------
b = M.baseline(city)
fc = json.load(open(ROOT / f'frontend/assets/data/cities/{city}/demographics/deso.geojson'))
j_of = {d: j for j, d in enumerate(b['deso'])}
shA, shB = b['mem'][admA].mean(0), b['mem'][admB].mean(0)
CERT = {'both': '#c2410c', 'A': PA, 'B': PB, 'maybe': '#a16207', 'never': '#0f766e'}
alpha = {'both': .9, 'A': .9, 'B': .9, 'maybe': .32, 'never': .16}
cls = lambda j: ('both' if shA[j] == 1 and shB[j] == 1 else 'A' if shA[j] == 1 else 'B' if shB[j] == 1
                 else 'maybe' if (shA[j] > 0 or shB[j] > 0) else 'never')
counts = {k: 0 for k in CERT}
polys, cols, sel, xs, ys = [], [], [], [], []
for f in fc['features']:
    code = str(f['properties']['deso'])
    if code not in j_of or code[4] != 'C': continue          # urban DeSOs (as FAVE counts them)
    c = cls(j_of[code]); counts[c] += 1
    g = f['geometry']; parts = [g['coordinates']] if g['type'] == 'Polygon' else g['coordinates']
    for poly in parts:
        ring = np.array(poly[0])[:, :2]
        polys.append(Polygon(ring, closed=True)); cols.append(matplotlib.colors.to_rgba(CERT[c], alpha[c]))
        xs += list(ring[:, 0]); ys += list(ring[:, 1])
        if code == deso: sel.append(ring)
gm.add_collection(PatchCollection(polys, facecolor=cols, edgecolor='white', lw=.15))
for ring in sel:
    gm.plot(ring[:, 0], ring[:, 1], color='white', lw=2.6, zorder=5); gm.plot(ring[:, 0], ring[:, 1], color=INK, lw=1.2, zorder=6)
lat0 = np.deg2rad(np.mean(ys)); gm.set_aspect(1 / np.cos(lat0))
x_lo, x_hi, y_lo, y_hi = np.percentile(xs, .5), np.percentile(xs, 99.5), np.percentile(ys, .5), np.percentile(ys, 99.5)
gm.set_xlim(x_lo, x_hi); gm.set_ylim(y_lo, y_hi)
if sel:
    cx, cy = np.mean(sel[0][:, 0]), np.mean(sel[0][:, 1])
    gm.annotate(deso, (cx, cy), (cx - .05 * (x_hi - x_lo), cy + .14 * (y_hi - y_lo)), fontsize=5.5, color=INK, ha='right', zorder=7,
                arrowprops=dict(arrowstyle='-', lw=.6, color=INK), path_effects=[pe.withStroke(linewidth=1.8, foreground='white')])
leg = [('both', 'certain for both'), ('A', 'only A'), ('B', 'only B'), ('maybe', 'possible'), ('never', 'never')]
for k, (c, t) in enumerate(leg):
    x0, y0 = (0.0 + 0.36 * (k % 3), -0.06 - 0.06 * (k // 3))
    gm.add_patch(Rectangle((x0, y0), 0.035, 0.035, transform=gm.transAxes, color=CERT[c], alpha=alpha[c], clip_on=False))
    gm.text(x0 + 0.05, y0 + 0.017, f'{t} ({counts[c]})', transform=gm.transAxes, fontsize=5.2, va='center')
gm.text(0.0, 1.03, 'e', transform=gm.transAxes, fontsize=6.5, fontweight='bold', bbox=dict(boxstyle='circle,pad=0.15', fc='white', ec=INK, lw=.6))
gm.text(0.08, 1.035, "Worst-served, per planner frame", transform=gm.transAxes, fontsize=5.8, va='center')

fig.savefig(out.with_suffix('.pdf'), bbox_inches='tight', pad_inches=.02); fig.savefig(out.with_suffix('.png'), dpi=300, bbox_inches='tight', pad_inches=.02)

# ---------------- numbers for the caption ----------------
def con(cs):
    return None if cs.get('already') or cs.get('impossible') else dict(removed=cs['options'][0]['removed'], keeps=cs['options'][0]['kept_versions'], of=cs['options'][0]['of'])
facts = dict(city=city, deso=deso, n_versions=M.N, n_true=int(v.sum()), n_reasons=len(reasons),
             outlined_reasons=[dict(r['reason'], number=k + 1, covers=reasons[k]['covers']) for k, r in ((k, reasons[k]) for k in SHOW)],
             top_reasons=[dict(r['reason'], covers=r['covers']) for r in reasons[:6]],
             A=dict(label=CFG['frames']['A']['label'], beliefs=A, true=int(v[admA].sum()), of=int(admA.sum()), concession=con(conA)),
             B=dict(label=CFG['frames']['B']['label'], beliefs=B, true=int(v[admB].sum()), of=int(admB.sum()), concession=con(conB)),
             fave_default=M.FAVE_DEFAULT, fave_default_true=bool(v[fave]), flip_from_default_within_A=flipA,
             map_classes_urban=counts, layout=dict(X=L['X'], Y=L['Y'], kind='shared' if SHARED else 'best for this statement'))
json.dump(facts, open(out.with_suffix('.json'), 'w'), indent=1)
print('wrote', out.with_suffix('.pdf'))
print(json.dumps({k: facts[k] for k in ('n_true', 'n_reasons', 'map_classes_urban')}), '| A', facts['A']['true'], '/', facts['A']['of'], facts['A']['concession'], '| B', facts['B']['true'], '/', facts['B']['of'], facts['B']['concession'])
