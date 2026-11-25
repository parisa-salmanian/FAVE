"""Add the POIs (and forbidden zones) that were missing outside meta["bbox"].

Background (24 Nov 2026): bake_city_data.py fetched POIs only inside the Nominatim
box of "<City>, Sweden", but kept homes (urban DeSOs, see cut_rural_outside.py) reach
outside it. This fetches the same Overpass selectors over the kept study area and
APPENDS only features that lie OUTSIDE the old box, so every POI already in the app
stays exactly as it was.

Study area for the fetch = union of the DeSO polygons that still have residential
buildings (synthpop), buffered by BUFFER_M so homes near the edge also see facilities
just across the kommun border. Fetched features are kept only if they fall inside
that buffered area (open sea has no POIs, so it adds nothing there).

Writes cities/<key>/meta.json "poi_area" = {bbox, buffer_m, fetched_at} and updates
pois/<cat>.geojson, pois/index.json counts and forbidden_zones.geojson.

Usage: .venv/bin/python tools/extend_poi_coverage.py malmo goteborg stockholm kalmar norrkoping uppsala
"""
from __future__ import annotations
import json, sys, time
from datetime import datetime, timezone
from pathlib import Path
import numpy as np
from shapely.geometry import shape, Point
from shapely.ops import unary_union, transform

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "frontend" / "assets" / "data"
sys.path.insert(0, str(ROOT / "tools"))
import bake_city_data as B

BUFFER_M = 2000
# Generic client name (no personal details in requests to external services).
B.USER_AGENT = {"User-Agent": "fave-baker/1.0"}
# overpass.osm.ch holds ONLY Swiss data (returns an empty, valid answer for Sweden) and
# overpass.kumi.systems timed out on 24 Nov 2026 -> use the main instance only.
B.OVERPASS_ENDPOINTS = ["https://overpass-api.de/api/interpreter"]
B.OVERPASS_BACKOFF_S = [5, 20, 60, 120]


def query(body: str) -> dict:
    """Overpass query that refuses an empty answer for a whole city box (= wrong/broken server)."""
    for attempt in range(6):
        try:
            opj = B.overpass_query(body)
        except RuntimeError as exc:  # 502/504/429 bursts on the public server
            print(f"   (Overpass busy: {exc}; retry {attempt + 1}/6 in 5 min)", flush=True)
            time.sleep(300)
            continue
        if opj.get("elements"):
            return opj
        time.sleep(30)
    raise RuntimeError("Overpass returned no elements for the whole study box repeatedly; refusing to treat as 'no POIs'")


def study_area(city: str):
    cdir = DATA / "cities" / city
    sp = json.loads((cdir / "synthpop" / "buildings.json").read_text())
    used = {d for d, p in zip(sp["de"], sp["pop"]) if d and p > 0}
    feats = json.loads((cdir / "demographics" / "deso.geojson").read_text())["features"]
    u = unary_union([shape(f["geometry"]).buffer(0) for f in feats if f["properties"]["deso"] in used])
    lat0 = u.centroid.y; kx = 111320 * np.cos(np.radians(lat0)); ky = 110540
    fwd = lambda x, y, z=None: ((np.asarray(x) - u.centroid.x) * kx, (np.asarray(y) - lat0) * ky)
    inv = lambda x, y, z=None: (np.asarray(x) / kx + u.centroid.x, np.asarray(y) / ky + lat0)
    area = transform(inv, transform(fwd, u).buffer(BUFFER_M))
    return area, sorted(used)


def main(cities: list[str]) -> None:
    for city in cities:
        cdir = DATA / "cities" / city
        meta_path = cdir / "meta.json"
        meta = json.loads(meta_path.read_text())
        s, w, n, e = meta["bbox"]
        inbox = lambda lon, lat: s <= lat <= n and w <= lon <= e
        area, used = study_area(city)
        aw, as_, ae, an = area.bounds
        fbox = [as_, aw, an, ae]  # south, west, north, east
        print(f"[{city}] study area: {len(used)} DeSOs + {BUFFER_M} m; fetch box lat {as_:.3f}-{an:.3f} lon {aw:.3f}-{ae:.3f} "
              f"(old box lat {s:.3f}-{n:.3f} lon {w:.3f}-{e:.3f})", flush=True)
        counts = json.loads((cdir / "pois" / "index.json").read_text()).get("counts", {})
        for cat, sel in B.POI_QUERIES.items():
            path = cdir / "pois" / f"{cat}.geojson"
            fc = json.loads(path.read_text(encoding="utf-8"))
            old_ids = {(f["properties"].get("osm_type"), f["properties"].get("id")) for f in fc["features"]}
            opj = query(B.build_overpass_body(fbox, sel))
            feats = B.filter_school_subtype(B.dedupe_pois(B.overpass_to_pois(opj, cat), cat), cat)
            add = []
            for f in feats:
                lon, lat = f["geometry"]["coordinates"]
                if inbox(lon, lat) or not area.contains(Point(lon, lat)):
                    continue
                if (f["properties"].get("osm_type"), f["properties"].get("id")) in old_ids:
                    continue
                add.append(f)
            fc["features"].extend(add)
            path.write_text(json.dumps(fc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            counts[cat] = len(fc["features"])
            print(f"   {cat}: +{len(add)} (now {len(fc['features'])})", flush=True)
            time.sleep(B.OVERPASS_INTER_QUERY_DELAY_S)
        # forbidden zones (water/wetland) so what-if never places a site in a lake in the new areas
        fz_path = cdir / "forbidden_zones.geojson"
        fz = json.loads(fz_path.read_text(encoding="utf-8")) if fz_path.exists() else {"type": "FeatureCollection", "features": []}
        old_box = shape({"type": "Polygon", "coordinates": [[[w, s], [e, s], [e, n], [w, n], [w, s]]]})
        opj = query(B.build_overpass_body_geom(fbox, B.FORBIDDEN_ZONE_SELECTORS))
        new = [f for f in B.overpass_to_polygons(opj)
               if (g := shape(f["geometry"])).is_valid and g.intersects(area) and not g.intersects(old_box)]  # anything touching the old box was already fetched
        for f in new:
            f["properties"] = {**(f.get("properties") or {}), "added": "poi_area"}
        # re-runs replace earlier additions instead of duplicating them
        fz["features"] = [f for f in fz["features"] if (f.get("properties") or {}).get("added") != "poi_area"] + new
        fz_path.write_text(json.dumps(fz, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        print(f"   forbidden_zones: +{len(new)} (now {len(fz['features'])})", flush=True)
        meta["poi_area"] = {"bbox": fbox, "buffer_m": BUFFER_M, "rule": "DeSOs with residents + buffer; POIs outside meta.bbox appended",
                            "fetched_at": datetime.now(timezone.utc).isoformat()}
        meta["counts"] = {**meta.get("counts", {}), **counts}
        meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
        idx = cdir / "pois" / "index.json"
        ix = json.loads(idx.read_text()); ix["counts"] = {**ix.get("counts", {}), **counts}
        idx.write_text(json.dumps(ix, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv[1:])
