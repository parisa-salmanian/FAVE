"""Offline geocoding of Läkemedelsverket's pharmacy register against OSM address points (local pbf), then
validation of OSM pharmacies vs the register. usage: geocode_register.py <addr.geojsonseq> <osm_pharm.geojsonseq> <kommun> <out.csv>"""
import sys, csv, json, re, unicodedata, numpy as np
from scipy.spatial import cKDTree
addrf, pharmf, kommun, out = sys.argv[1:5]
REG = '/Users/pasaaa/Projects/FAVE_novelty_notes/35_data_first_problem_hunt_16dec/extdata_small/official/apotek_lakemedelsverket_20261216.csv'
def norm(s): return re.sub(r'\s+', ' ', unicodedata.normalize('NFC', (s or '').lower())).strip()
def split(a):
    m = re.match(r'^(.*?)[\s,]+(\d+)\s*([a-zA-Z]?)\b', a or '')
    return (norm(m.group(1)), m.group(2), m.group(3).lower()) if m else (norm(a), '', '')
def cen(g):
    if g['type'] == 'Point': return g['coordinates']
    r = np.array(g['coordinates'][0] if g['type'] == 'Polygon' else g['coordinates'][0][0]); return r.mean(0).tolist()
idx, idx2, idx_st, idx_pc = {}, {}, {}, {}
for l in open(addrf, encoding='utf-8'):
    f = json.loads(l.strip('\x1e\n')); p = f['properties']
    st, hn = norm(p.get('addr:street')), (p.get('addr:housenumber') or '').lower()
    m = re.match(r'(\d+)\s*([a-z]?)', hn)
    if not st or not m: continue
    pc = (p.get('addr:postcode') or '').replace(' ', ''); xy = cen(f['geometry'])
    idx.setdefault((st, m.group(1), m.group(2)), []).append((xy, pc)); idx2.setdefault((st, m.group(1)), []).append((xy, pc))
    idx_st.setdefault(st, []).append((xy, pc))
    if pc: idx_pc.setdefault(pc, []).append(xy)
rows = [r for r in csv.DictReader(open(REG, encoding='utf-8')) if r['kommun'] in kommun.split('|')]
ok = 0; outrows = []; how = {}
def try_addr(a, pc):
    st, n, lt = split(a)
    cand = idx.get((st, n, lt)) or idx2.get((st, n)) or []
    best = [c for c in cand if c[1] == pc] or cand
    if best: return np.mean([c[0] for c in best], 0), 'addr'
    sc_ = [c for c in idx_st.get(st, []) if c[1] == pc]
    if sc_: return np.mean([c[0] for c in sc_], 0), 'street_in_postcode'
    return None, None
for r in rows:
    pc = r['postcode'].replace(' ', ''); xy, m = None, None
    for part in [r['address']] + [x.strip() for x in r['address'].split(',')[1:]]:
        xy, m = try_addr(part, pc)
        if xy is not None: break
    if xy is None and pc in idx_pc and len(idx_pc[pc]) >= 3:
        xy, m = np.median(np.array(idx_pc[pc]), 0), 'postcode_centroid'
    if xy is not None:
        r['lon'], r['lat'] = f'{xy[0]:.6f}', f'{xy[1]:.6f}'; ok += 1; r['extra'] += ';geocode=' + m; how[m] = how.get(m, 0) + 1
    outrows.append(r)
print(how)
print(kommun, 'register rows', len(rows), 'geocoded', ok)
# OSM pharmacies vs register (within 150 m)
osm = []
for l in open(pharmf, encoding='utf-8'):
    f = json.loads(l.strip('\x1e\n')); osm.append(cen(f['geometry']))
osm = np.array(osm); g = np.array([[float(r['lon']), float(r['lat'])] for r in outrows if r['lon']])
sc = np.array([111320 * np.cos(np.radians(59)), 110540])
d_reg, _ = cKDTree(osm * sc).query(g * sc)
print(f'register pharmacies with an OSM pharmacy within 150 m: {np.mean(d_reg <= 150):.0%} (n={len(g)}); median {np.median(d_reg):.0f} m')
with open(out, 'w', newline='', encoding='utf-8') as fo:
    w = csv.DictWriter(fo, fieldnames=outrows[0].keys()); w.writeheader(); w.writerows(outrows)
