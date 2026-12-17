"""Bake the CARTOON 3D map layers for one city area from the local OSM extract (prototype, 17 Dec 2026).
Outputs frontend/assets/data/cities/<city>/cartoon/:
  ground.geojson  flat nature/water areas with a 'k' class (forest, grass, park, water, wetland, farmland, pitch)
  roads.geojson   highway lines with a 'k' class (major, minor, path, rail)
  trees.json      {"t": [[lon, lat, height_m, crown_m, variant], ...]}  scattered in forest/wood (dense), parks (sparse),
                  plus OSM natural=tree points; never inside a building footprint.
Usage: .venv/bin/python tools/cartoon/bake_cartoon.py vaxjo W S E N [tW tS tE tN]
  ground + major/minor roads cover W S E N (make it wide, so no hard edge shows); trees, service roads and paths only
  cover the optional inner box tW tS tE tN (default = the same box).      (needs osmium; reads tools/osrm/data/sweden-latest.osm.pbf)
Data © OpenStreetMap contributors (ODbL)."""
import json, random, subprocess, sys, tempfile, math
from pathlib import Path
from shapely.geometry import shape, Point, box, mapping
from shapely.strtree import STRtree
from shapely.prepared import prep

ROOT = Path(__file__).resolve().parents[2]
PBF = ROOT / 'tools/osrm/data/sweden-latest.osm.pbf'
BLDG = {'vaxjo': 'frontend/assets/data/lantmateriat-byggnadsverk-buildings-wgs84-11-12-2024.geojson'}
city, W, S, E_, N = sys.argv[1], *map(float, sys.argv[2:6])
TB = tuple(map(float, sys.argv[6:10])) if len(sys.argv) >= 10 else (W, S, E_, N)
OUT = ROOT / f'frontend/assets/data/cities/{city}/cartoon'; OUT.mkdir(parents=True, exist_ok=True)
random.seed(42)
tmp = Path(tempfile.mkdtemp())

def osm(filters, name):
    subprocess.run(['osmium', 'extract', '-b', f'{W},{S},{E_},{N}', str(PBF), '-o', str(tmp / 'a.pbf'), '--overwrite'], check=True) \
        if not (tmp / 'a.pbf').exists() else None
    subprocess.run(['osmium', 'tags-filter', str(tmp / 'a.pbf'), *filters, '-o', str(tmp / f'{name}.pbf'), '--overwrite'], check=True)
    subprocess.run(['osmium', 'export', str(tmp / f'{name}.pbf'), '-f', 'geojsonseq', '-o', str(tmp / f'{name}.gjs'), '--overwrite',
                    '--geometry-types=point,linestring,polygon'], check=True, capture_output=True)
    return [json.loads(l.strip('\x1e')) for l in open(tmp / f'{name}.gjs') if l.strip()]

def ground_class(p):
    n, lu, le = p.get('natural'), p.get('landuse'), p.get('leisure')
    if n == 'water' or p.get('water') or lu in ('reservoir', 'basin'): return 'water'
    if n in ('wood',) or lu == 'forest': return 'forest'
    if n == 'wetland': return 'wetland'
    if n == 'scrub': return 'scrub'
    if le in ('park', 'garden') or lu in ('recreation_ground', 'cemetery'): return 'park'
    if le in ('pitch', 'playground'): return 'pitch'
    if lu in ('grass', 'meadow', 'allotments', 'village_green'): return 'grass'
    if lu == 'farmland': return 'farmland'
    return None

clip = box(W, S, E_, N); tclip = box(*TB)
feats = osm(['n/natural=tree', 'nwr/landuse=forest,grass,meadow,recreation_ground,cemetery,allotments,village_green,farmland,reservoir,basin',
             'nwr/natural=wood,scrub,wetland,water', 'nwr/leisure=park,garden,pitch,playground', 'nwr/water'], 'nature')
ground, tree_pts, polys = [], [], []
for f in feats:
    g = shape(f['geometry'])
    if f['geometry']['type'] == 'Point':
        if f['properties'].get('natural') == 'tree' and tclip.contains(g): tree_pts.append(g)
        continue
    if g.geom_type not in ('Polygon', 'MultiPolygon'): continue
    k = ground_class(f['properties'])
    if not k: continue
    g = g.intersection(clip).buffer(0)
    if g.is_empty: continue
    ground.append({'type': 'Feature', 'properties': {'k': k}, 'geometry': mapping(g.simplify(0.00001))})
    gt = g.intersection(tclip)
    if not gt.is_empty: polys.append((k, gt))
order = {'farmland': 0, 'grass': 1, 'wetland': 2, 'scrub': 2, 'park': 3, 'pitch': 4, 'forest': 5, 'water': 6}
ground.sort(key=lambda f: order.get(f['properties']['k'], 1))
(OUT / 'ground.geojson').write_text(json.dumps({'type': 'FeatureCollection', 'features': ground}))

RK = {'motorway': 'major', 'trunk': 'major', 'primary': 'major', 'secondary': 'major', 'tertiary': 'major',
      'motorway_link': 'major', 'trunk_link': 'major', 'primary_link': 'major', 'secondary_link': 'major',
      'residential': 'minor', 'unclassified': 'minor', 'living_street': 'minor', 'service': 'service', 'pedestrian': 'path',
      'footway': 'path', 'cycleway': 'path', 'path': 'path', 'track': 'path', 'steps': 'path'}
roads = []
for f in osm(['w/highway', 'w/railway=rail'], 'roads'):
    p = f['properties']; k = 'rail' if p.get('railway') == 'rail' else RK.get(p.get('highway'))
    if not k or f['geometry']['type'] != 'LineString': continue
    g = shape(f['geometry']).intersection(clip if k in ('major', 'minor', 'rail') else tclip)
    if g.is_empty: continue
    roads.append({'type': 'Feature', 'properties': {'k': k}, 'geometry': mapping(g)})
(OUT / 'roads.geojson').write_text(json.dumps({'type': 'FeatureCollection', 'features': roads}))

# buildings + roads as obstacles for scattered trees
obst = []
for f in json.load(open(ROOT / BLDG[city]))['features']:
    g = shape(f['geometry'])
    if g.intersects(tclip): obst.append(g.buffer(0.00004))   # ~3 m around buildings
for f in roads:
    if f['properties']['k'] != 'path': obst.append(shape(f['geometry']).buffer(0.00012))   # ~8-12 m clear of roads
tree = STRtree(obst)
def free(pt): return not any(obst[i].contains(pt) for i in tree.query(pt))

lat0 = (TB[1] + TB[3]) / 2; m_lat = 1 / 111320; m_lon = 1 / (111320 * math.cos(math.radians(lat0)))
SPACING = {'forest': 70, 'park': 50}   # metres between trees; only real woods and parks (not verges, lawns, street-tree points)
MIN_AREA = {'forest': 0, 'park': 2500}   # m²: small green pockets stay plain
# Soft edge: full density within FADE[0] m of the city centre, thinning to none at FADE[1] m (no rectangle when zoomed out).
CENTER = {'vaxjo': (14.806, 56.879)}.get(city, ((W + E_) / 2, (S + N) / 2)); FADE = (5000, 12000)
def keep(px, py):
    d = math.hypot((px - CENTER[0]) / m_lon, (py - CENTER[1]) / m_lat)
    return random.random() < max(0.0, min(1.0, (FADE[1] - d) / (FADE[1] - FADE[0])))
out = []
for k, g in polys:
    sp = SPACING.get(k)
    if not sp: continue
    if g.area / (m_lat * m_lon) < MIN_AREA.get(k, 0): continue
    pg = prep(g); minx, miny, maxx, maxy = g.bounds
    y = miny
    while y < maxy:
        x = minx
        while x < maxx:
            px = x + random.uniform(-.45, .45) * sp * m_lon; py = y + random.uniform(-.45, .45) * sp * m_lat
            pt = Point(px, py)
            if keep(px, py) and pg.contains(pt) and free(pt):
                h = random.uniform(9, 18) if k == 'forest' else random.uniform(6, 12)
                out.append([round(px, 6), round(py, 6), round(h, 1), round(h * random.uniform(.32, .42), 1),
                            0 if k == 'forest' and random.random() < .55 else 1])   # 0 = conifer, 1 = round crown
            x += sp * m_lon
        y += sp * m_lat
random.shuffle(out)   # so the browser can thin by taking every n-th tree without stripes
(OUT / 'trees.json').write_text(json.dumps({'t': out}, separators=(',', ':')))
print(f'{city}: ground {len(ground)}, roads {len(roads)}, trees {len(out)} -> {OUT}')
