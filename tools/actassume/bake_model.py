"""Bake the compact "Act or Assume?" model for FAVE (dev-time only; no runtime API calls).

Pipeline (see README.md in this folder): build_graph.py -> gtfs_extract.py -> care_v3.py produce
<work>/v3_<city>.npz (walk + GTFS transit minutes facility x home, candidates, units, residents, poverty data).
This script groups homes exactly (identical base count, candidate reach and closure effects) per scenario
(mode x target x walking speed x closure unit) and writes, for the backend solver and the map:
  frontend/assets/data/cities/<city>/actassume/model.npz   groups, homes, weights
  frontend/assets/data/cities/<city>/actassume/meta.json   axes, facilities, candidates, sources
usage: python tools/actassume/bake_model.py <work dir> <city> <facilities.csv>"""
import sys, json, csv, glob, itertools, numpy as np
from pathlib import Path
from scipy.spatial import cKDTree
from shapely.geometry import shape
W, city, FCSV = sys.argv[1:4]
ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'frontend/assets/data/cities' / city / 'actassume'; OUT.mkdir(parents=True, exist_ok=True)
EXT = Path('/Users/pasaaa/Projects/FAVE_novelty_notes/35_data_first_problem_hunt_16dec/extdata_small')
Z = np.load(f'{W}/v3_{city}.npz'); ALLF = Z['ALLF']; nF = int(Z['nF']); W5 = Z['W5']; unit = Z['unit']
P = Z['P']; dinc = Z['dinc']; home_at = Z['home_at']; ll = Z['ll']
TR = {5.0: Z['TR50'], 4.0: Z['TR40'], 3.5: Z['TR35']}
nC = len(ALLF) - nF; H = len(P)
sc = np.array([111320 * np.cos(np.radians(ll[:, 1].mean())), 110540]); X = ll * sc
g_ = np.load(f'{W}/graph_{city}.npz'); s_, w_, n_, e_ = g_['bbox']
inb = lambda q: (q[:, 0] >= w_) & (q[:, 0] <= e_) & (q[:, 1] >= s_) & (q[:, 1] <= n_)
C, Cn, Ck = [], [], []
for r in csv.DictReader(open(EXT / 'official/vardcentraler_1177_20261216.csv', encoding='utf-8')):
    try: C.append([float(r['lon']), float(r['lat'])]); Cn.append(r['name']); Ck.append('add_vc')
    except ValueError: pass
for f in json.load(open(EXT / 'scb_handel/handel2020.json'))['features']:
    c = shape(f['geometry']).centroid; C.append([c.x, c.y]); Cn.append(str(f['properties'].get('namn') or f['properties'].get('name') or 'retail centre')); Ck.append('add_retail')
C = np.array(C); keep = inb(C) & (cKDTree(ALLF[:nF] * sc).query(C * sc)[0] > 150) & (cKDTree(X).query(C * sc)[0] < 2000)
Cn = [a for a, b in zip(Cn, keep) if b]; Ck = [a for a, b in zip(Ck, keep) if b]; assert len(Cn) == nC
_rows = list(csv.DictReader(open(FCSV, encoding='utf-8')))
# same bbox filter as care_v3.py, so names stay aligned with the facility rows of v3_<city>.npz
_rows = [r for r in _rows if w_ <= float(r['lon']) <= e_ and s_ <= float(r['lat']) <= n_]
Fn = [r['name'] for r in _rows]
assert len(Fn) == nF and np.allclose([[float(r['lon']), float(r['lat'])] for r in _rows], ALLF[:nF], atol=1e-5), 'facility names misaligned'
# display names: append the RegSO district (OSM-only pharmacies are often just 'apotek')
from shapely.geometry import Point
from shapely.strtree import STRtree
try:
    RG = json.load(open(ROOT / f'frontend/assets/data/{city}_regso.geojson', encoding='utf-8'))['features']
    RS = [shape(f['geometry']) for f in RG]; RT = STRtree(RS)
    def district(lon, lat):
        hit = RT.query(Point(lon, lat), predicate='within')
        if len(hit): return RG[int(hit[0])]['properties']['regsonamn']
        i = RT.nearest(Point(lon, lat)); return RG[int(i)]['properties']['regsonamn']
except FileNotFoundError:
    district = lambda lon, lat: ''
Fd = [district(*ALLF[i]) for i in range(nF)]; Cd = [district(*ALLF[nF + c]) for c in range(nC)]

def poor_of(p):
    if p == 'areatype': return home_at <= 2
    cut = .25 if p == 'quartile' else 1 / 3
    o = np.argsort(dinc, kind='stable'); cm = np.cumsum(P[o]) / P.sum(); m = np.zeros(H, bool); m[o[cm <= cut]] = True; return m
POV = ['quartile', 'third', 'areatype']; POOR = np.array([poor_of(p) for p in POV])          # 3 x H
MODES = ['walk', 'walk+transit']; TARGETS = [15, 20, 25, 30]; SPEEDS = [5.0, 4.0, 3.5]; UNITS = ['pharmacy', 'centrum']
combos = list(itertools.product(MODES, TARGETS, SPEEDS, UNITS))
G = dict(combo=[], b=[], reach_ptr=[0], reach=[], ej_ptr=[0], ej=[], home_ptr=[0], home=[])
base_store = np.zeros((len(combos), H), np.int8)
only_store = np.full((len(combos), H), -1, np.int16)        # the single existing facility of a base-1 home (pharmacy unit) / -1
for ci, (m, t, s, u) in enumerate(combos):
    T = W5 * (5.0 / s) if m == 'walk' else np.minimum(W5 * (5.0 / s), TR[s])
    R = T <= t; RE, RC = R[:nF], R[nF:]
    if u == 'pharmacy':
        base = RE.sum(0); rc = RC; E = RE
    else:
        uu, ui = np.unique(unit[:nF], return_inverse=True)
        UR = np.zeros((len(uu), H), bool); NM = np.zeros((len(uu), H), np.int16)
        for k in range(len(uu)): UR[k] = RE[ui == k].any(0); NM[k] = RE[ui == k].sum(0)
        base = UR.sum(0); pos = {v: i for i, v in enumerate(uu)}; rc = RC.copy()
        for c in range(nC):
            if unit[nF + c] in pos: rc[c] &= ~UR[pos[unit[nF + c]]]
        E = RE & (NM[ui] == 1)
    base_store[ci] = np.minimum(base, 127)
    one = (base == 1); only_store[ci, one] = np.argmax(E[:, one], 0)
    rel = np.nonzero(base <= 2)[0]; rcp = np.packbits(rc[:, rel], axis=0).T; groups = {}
    for i, h in enumerate(rel):
        ej = tuple(np.nonzero(E[:, h])[0]) if base[h] >= 1 else ()
        groups.setdefault((int(base[h]), rcp[i].tobytes(), ej), []).append(h)
    for (b, _, ej), hs in groups.items():
        G['combo'].append(ci); G['b'].append(b)
        r_ = np.nonzero(rc[:, hs[0]])[0]; G['reach'] += r_.tolist(); G['reach_ptr'].append(len(G['reach']))
        G['ej'] += list(ej); G['ej_ptr'].append(len(G['ej']))
        G['home'] += hs; G['home_ptr'].append(len(G['home']))
    print(ci, (m, t, s, u), 'groups so far', len(G['b']), flush=True)
np.savez_compressed(OUT / 'model.npz', **{k: np.array(v, np.int32) for k, v in G.items()},
                    P=P.astype(np.float32), ll=ll.astype(np.float32), poor=POOR, base=base_store, only=only_store)
meta = dict(city=city, axes=dict(mode=MODES, target=TARGETS, speed=SPEEDS, poverty=POV, closure=UNITS),
            combos=[list(c) for c in combos], n_homes=H, residents=float(P.sum()),
            poor_totals={p: float(P[POOR[i]].sum()) for i, p in enumerate(POV)},
            facilities=[dict(i=i, name=Fn[i], district=Fd[i], lon=float(ALLF[i][0]), lat=float(ALLF[i][1]), unit=int(unit[i])) for i in range(nF)],
            candidates=[dict(i=c, name=Cn[c], district=Cd[c], kind=Ck[c], lon=float(ALLF[nF + c][0]), lat=float(ALLF[nF + c][1])) for c in range(nC)],
            sources=dict(pharmacies='Läkemedelsverket apoteksregister (CC BY 4.0) geocoded offline + OSM-only pharmacies',
                         candidates='1177 Hitta vård vårdcentraler (no stated licence; names/coordinates for research use) + SCB Handelsområden 2020',
                         transit='GTFS Sverige 2 (Samtrafiken/Trafiklab, CC0), Tue 2026-11-10, arrive by 10:30-11:15',
                         walk='OSM walk network (fixed cycleway filter), straight-line access x 1.3 for transit stops',
                         poverty='DeSO income (EpiCity/SCB); SCB RegSO områdestyp 2023 (TAB6586)'))
json.dump(meta, open(OUT / 'meta.json', 'w'), ensure_ascii=False)
print('wrote', OUT, 'groups', len(G['b']), 'homes in groups', len(G['home']))
