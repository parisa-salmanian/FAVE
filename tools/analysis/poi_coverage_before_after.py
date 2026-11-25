"""Before (git HEAD of fix/clean-equity-model) vs after (working tree) walking access per city.
Urban residents (DeSO letter C), synthpop-weighted. Usage: .venv/bin/python tools/analysis/poi_coverage_before_after.py"""
import json, subprocess, numpy as np
BASE = "fix/clean-equity-model"
def load(path, before):
    if not before: return json.load(open(path))
    raw = subprocess.run(["git", "show", f"{BASE}:{path}"], capture_output=True).stdout
    return json.loads(subprocess.run(["git", "lfs", "smudge"], input=raw, capture_output=True).stdout)
TGT = {"pharmacy": 20, "grocery": 10, "school_primary": 15}
for city in ["vaxjo", "malmo", "goteborg", "stockholm", "kalmar", "norrkoping", "uppsala"]:
    D = f"frontend/assets/data/cities/{city}/"
    row = [city]
    for before in (True, False):
        sp = load(D + "synthpop/buildings.json", before)
        pop = {k: p for k, p, d in zip(sp["k"], sp["pop"], sp["de"]) if p > 0 and len(d) > 4 and d[4] == "C"}
        tot = sum(pop.values())
        cells = [f"{tot/1000:.0f}k"]
        for cat, t in TGT.items():
            r = load(D + f"routing/walking/{cat}.json", before)
            mins = {k: m[0] / 1000 / 5 * 60 for k, m in zip(r["key"], r["m"]) if m}
            w = np.array([pop[k] for k in pop]); x = np.array([mins.get(k, np.nan) for k in pop])
            ok = np.isfinite(x)
            cells.append(f"{np.average(x[ok], weights=w[ok]):.0f}m/{100*w[ok][x[ok] > 2*t].sum()/tot:.1f}%")
        row.append(" ".join(cells))
    print(f"{row[0]:<11} BEFORE {row[1]:<40} AFTER {row[2]}")
print("cells: urban residents | per service: mean walk min / % urban residents beyond 2x target (pharmacy 20, grocery 10, primary school 15 min)")
