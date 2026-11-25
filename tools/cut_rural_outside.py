"""Cut rural homes that lie outside a city's study area (the same kind of cut as Växjö).

Background (24 Nov 2026): POIs were fetched only inside meta["bbox"] (the Nominatim
box of "<City>, Sweden"), but the building extracts cover the whole kommun, so homes
outside the box had no facilities around them. Urban districts outside the box are
real city areas and KEEP their buildings (their POIs are re-fetched instead). Rural
districts outside the box are not part of the study area and are removed.

Rule (per city):
  dropped DeSO  = DeSO that is NOT urban (SCB code letter != 'C') and has > 50% of its
                  synthetic residents outside meta["bbox"].
  drop building = centroid inside a dropped DeSO polygon, OR centroid in no DeSO
                  polygon and outside meta["bbox"].
Whole DeSOs are dropped (never split), so synthpop still places each kept DeSO's full
SCB population on that DeSO's own buildings.

Writes the cut building file in place (git keeps the old one) and a report
cities/<key>/study_area.json listing the dropped DeSOs.

Usage: .venv/bin/python tools/cut_rural_outside.py kalmar norrkoping uppsala goteborg [--dry]
"""
from __future__ import annotations
import json, sys
from collections import defaultdict
from pathlib import Path
from shapely.geometry import shape, Point
from shapely.strtree import STRtree

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "frontend" / "assets" / "data"
sys.path.insert(0, str(ROOT / "tools"))
from bake_routing import BUILDING_FILES, centroid_lonlat  # same centroid as the routing keys


def main(cities: list[str], dry: bool) -> None:
    for city in cities:
        cdir = DATA / "cities" / city
        s, w, n, e = json.loads((cdir / "meta.json").read_text())["bbox"]
        inbox = lambda lon, lat: s <= lat <= n and w <= lon <= e
        sp = json.loads((cdir / "synthpop" / "buildings.json").read_text())
        tot, out = defaultdict(float), defaultdict(float)
        for k, p, d in zip(sp["k"], sp["pop"], sp["de"]):
            lon, lat = map(float, k.split(","))
            tot[d] += p
            out[d] += p * (not inbox(lon, lat))
        dropped = sorted(d for d in tot if d and len(d) > 4 and d[4] != "C" and tot[d] > 0 and out[d] / tot[d] > 0.5)
        feats = json.loads((cdir / "demographics" / "deso.geojson").read_text())["features"]
        polys = [shape(f["geometry"]) for f in feats]
        codes = [f["properties"]["deso"] for f in feats]
        tree = STRtree(polys)

        def deso_of(lon: float, lat: float) -> str | None:
            pt = Point(lon, lat)
            for i in tree.query(pt):
                if polys[i].contains(pt):
                    return codes[i]
            return None

        path = DATA / BUILDING_FILES[city]
        fc = json.loads(path.read_text(encoding="utf-8"))
        keep, ndrop_deso, ndrop_nodeso = [], 0, 0
        dset = set(dropped)
        for f in fc["features"]:
            c = centroid_lonlat(f.get("geometry") or {})
            if c is None:
                keep.append(f); continue
            d = deso_of(*c)
            if d in dset:
                ndrop_deso += 1; continue
            if d is None and not inbox(*c):
                ndrop_nodeso += 1; continue
            keep.append(f)
        pop_drop = sum(tot[d] for d in dropped)
        print(f"{city}: drop {len(dropped)} DeSOs ({pop_drop:.0f} residents, {100*pop_drop/sum(tot.values()):.1f}%); "
              f"buildings {len(fc['features'])} -> {len(keep)} (in dropped DeSOs {ndrop_deso}, no DeSO & outside box {ndrop_nodeso})")
        print("   dropped:", dropped)
        if dry:
            continue
        fc["features"] = keep
        path.write_text(json.dumps(fc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        (cdir / "study_area.json").write_text(json.dumps({
            "rule": "non-urban DeSO (letter != C) with >50% residents outside meta.bbox dropped; "
                    "buildings in no DeSO and outside meta.bbox dropped",
            "meta_bbox": [s, w, n, e], "dropped_deso": dropped,
            "dropped_residents": round(pop_drop), "buildings_before": len(fc["features"]) + ndrop_deso + ndrop_nodeso,
            "buildings_after": len(keep)}, indent=2), encoding="utf-8")


if __name__ == "__main__":
    a = [x for x in sys.argv[1:] if not x.startswith("--")]
    main(a, "--dry" in sys.argv)
