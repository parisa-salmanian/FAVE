"""Final pharmacy set = Läkemedelsverket register, geocoded offline (geocode_register.py) + last fallback: a register
row still without coordinates is placed at an OSM pharmacy (or named OSM place/mall) whose name shares a distinctive
place token with the register name/address. usage: final_pharm.py <reg_geocoded.csv> <osm_pharm.geojsonseq> <osm_big.pbf-derived named.geojsonseq> <out.csv>"""
import sys, csv, json, re, numpy as np
reg, ph, named, out = sys.argv[1:5]
ADDR = sys.argv[5]
pc3 = {}
for l in open(ADDR, encoding='utf-8'):
    f = json.loads(l.strip('\x1e\n')); pc = (f['properties'].get('addr:postcode') or '').replace(' ', '')
    if len(pc) == 5 and f['geometry']['type'] == 'Point': pc3.setdefault(pc[:3], []).append(f['geometry']['coordinates'])
pc3 = {k: np.median(np.array(v), 0) for k, v in pc3.items() if len(v) >= 20}
STOP = set('västra östra norra södra stora lilla city gatan vägen torget plan sky flygplats bangatan apotek apoteket hjärtat kronans doz lloyds centrum center galleria torg sjukhus sjukhuset stockholm göteborg ica maxi kvantum vårdcentral the of i och apoteksgruppen'.split())
def toks(s): return {t for t in re.findall(r'[a-zåäöéü]{4,}', (s or '').lower()) if t not in STOP}
def cen(g):
    if g['type'] == 'Point': return g['coordinates']
    r = np.array(g['coordinates'][0] if g['type'] == 'Polygon' else g['coordinates'][0][0]); return r.mean(0).tolist()
cands = []
for fn, kind in ((ph, 'osm_pharmacy'), (named, 'osm_named')):
    for l in open(fn, encoding='utf-8'):
        f = json.loads(l.strip('\x1e\n')); p = f['properties']
        nm = ' '.join(str(p.get(k, '')) for k in ('name', 'brand', 'addr:street', 'addr:place'))
        cands.append((toks(nm), cen(f['geometry']), kind, p.get('name', '')))
rows = [r for r in csv.DictReader(open(reg, encoding='utf-8')) if not re.search(r'stängt|infektion|apoteket nova', r['name'].lower())]; fixed = 0; still = []
for r in rows:
    if r['lon']: continue
    t = toks(r['name'] + ' ' + r['address'])
    hit = [c for c in cands if c[2] == 'osm_pharmacy' and t & c[0]] or [c for c in cands if c[2] == 'osm_named' and t & c[0]]
    if hit:
        H = np.array([h[1] for h in hit]) * [55800, 110540]
        if np.ptp(H[:, 0]) > 1500 or np.ptp(H[:, 1]) > 1500: hit = []   # ambiguous place token -> reject
        ref = pc3.get(r['postcode'].replace(' ', '')[:3])
        if hit and (ref is None or np.hypot(*((np.median(np.array([h[1] for h in hit]), 0) - ref) * [55800, 110540])) > 5000): hit = []
    if hit:
        xy = np.median(np.array([h[1] for h in hit]), 0); r['lon'], r['lat'] = f'{xy[0]:.6f}', f'{xy[1]:.6f}'
        r['extra'] += f';geocode=name_token:{hit[0][2]}:{hit[0][3]}'; fixed += 1
    else: still.append(r['name'])
w = csv.DictWriter(open(out, 'w', newline='', encoding='utf-8'), fieldnames=rows[0].keys()); w.writeheader(); w.writerows([r for r in rows if r['lon']])
print('name-token fixed', fixed, '| still missing', len(still), still)
