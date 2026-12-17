"""Build an OSMnx graph from a LOCAL OSM extract instead of the public Overpass API.

Why (24 Nov 2026): overpass-api.de answered "at capacity" (502) for the large
road-network downloads needed by bake_access2sfca.py. The same graph can be built
from a local .osm.pbf (Geofabrik Sweden, tools/osrm/data/sweden-latest.osm.pbf):
  1. osmium clips the bbox and keeps highway ways (+ their nodes),
  2. the ways are filtered with OSMnx's OWN network_type filter string
     (osmnx._overpass._get_osm_filter), evaluated with Overpass semantics
     (["k"] = key exists; ["k"!~"re"] = key missing or no unanchored regex match),
  3. ox.graph_from_xml builds + simplifies the graph like graph_from_bbox does
     (walk is bidirectional, as in osmnx settings.bidirectional_network_types).

Usage from code: G = graph_from_local_pbf(pbf, (s, w, n, e), "walk")
"""
from __future__ import annotations
import re, subprocess, tempfile
import xml.etree.ElementTree as ET
from pathlib import Path
import osmnx as ox
from osmnx import _overpass

DEFAULT_PBF = Path(__file__).resolve().parent / "osrm" / "data" / "sweden-latest.osm.pbf"
_COND = re.compile(r'\["([^"]+)"(?:(!?~)"([^"]*)")?\]')


_FOOT_OK = {"yes", "designated", "permissive"}


def _parse_filter(network_type: str):
    conds = []
    filt = _overpass._get_osm_filter(network_type)
    if network_type == "walk":
        # Fix 16 Dec 2026: OSMnx's walk filter drops every highway=cycleway, but Swedish
        # shared foot/cycle paths ("gång- och cykelväg") are tagged cycleway + foot=designated.
        # Dropping them cut Stockholm's walk network in two at the water (only roads with
        # foot=no crossed), so retain_all=False kept just the southern half. Cycleways are
        # instead kept when foot is explicitly allowed (see _passes).
        filt = filt.replace("|cycleway|", "|")
    for key, op, rx in _COND.findall(filt):
        conds.append((key, op or "exists", re.compile(rx) if rx else None))
    if network_type == "walk":
        conds.append(("__cycleway_foot__", "cycleway_foot", None))
    return conds


def _passes(tags: dict, conds) -> bool:
    for key, op, _ in conds:
        if op == "cycleway_foot" and tags.get("highway") == "cycleway" and tags.get("foot") not in _FOOT_OK:
            return False
    return _passes_base(tags, [c for c in conds if c[1] != "cycleway_foot"])


def _passes_base(tags: dict, conds) -> bool:
    for key, op, rx in conds:
        v = tags.get(key)
        if op == "exists":
            if v is None:
                return False
        elif op == "!~":
            if v is not None and rx.search(v):
                return False
        elif op == "~":
            if v is None or not rx.search(v):
                return False
    return True


def graph_from_local_pbf(pbf: Path, bbox_swne, network_type: str, workdir: Path | None = None):
    s, w, n, e = bbox_swne
    tmp = Path(workdir or tempfile.mkdtemp())
    clip = tmp / f"clip_{s:.3f}_{w:.3f}_{n:.3f}_{e:.3f}.osm.pbf"
    hw = tmp / f"hw_{s:.3f}_{w:.3f}_{n:.3f}_{e:.3f}.osm"
    if not hw.exists():
        subprocess.run(["osmium", "extract", "-b", f"{w},{s},{e},{n}", "-s", "complete_ways",
                        str(pbf), "-o", str(clip), "--overwrite"], check=True)
        subprocess.run(["osmium", "tags-filter", str(clip), "w/highway", "-o", str(hw),
                        "--overwrite", "-f", "osm"], check=True)
    conds = _parse_filter(network_type)
    tree = ET.parse(hw)
    root = tree.getroot()
    drop = []
    for way in root.findall("way"):
        tags = {t.get("k"): t.get("v") for t in way.findall("tag")}
        if not _passes(tags, conds):
            drop.append(way)
    for way in drop:
        root.remove(way)
    for rel in root.findall("relation"):
        root.remove(rel)
    out = tmp / f"{network_type}_{hw.stem}.osm"
    tree.write(out, encoding="utf-8", xml_declaration=True)
    bidir = network_type in ox.settings.bidirectional_network_types
    G = ox.graph_from_xml(str(out), bidirectional=bidir, simplify=True, retain_all=False)
    out.unlink(missing_ok=True)
    return G
