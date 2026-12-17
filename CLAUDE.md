# CLAUDE.md

Working notes for Claude (and human contributors) on the FAVE codebase. Keep
this file accurate — it is the single source of truth for conventions that
are not obvious from the code alone.

## What FAVE is

Visual analytics system for urban accessibility fairness across Swedish
cities. FastAPI backend (`api/`), vanilla-JS frontend (`frontend/`), local
LLM via Ollama. See `README.md` for the user-facing description.

## Hard rule: no external APIs at runtime

The running app must never call external APIs. Everything the frontend or
backend needs at runtime has to live in `frontend/assets/data/`. External
APIs (Nominatim, Overpass, OSRM) are only allowed inside the offline bake
scripts under `tools/`, which run during development.

If you find yourself adding a `fetch()` call to an external host in code that
runs at request time, stop. Either bake the data first or use the local
fallback (Euclidean distances, in-memory POI cache, etc.). The only
"external" service the running app may talk to is the local Ollama daemon at
`http://127.0.0.1:11434` — it ships with the dev environment.

## Supported cities

The frontend offers a fixed set of cities. The canonical list lives in two
places that must stay in sync:

- `tools/bake_city_data.py` → `CITIES` dict (key → Nominatim query string)
- `frontend/assets/js/main.js` → `LOCAL_CITY_NAMES`, `BUILDING_URL_BY_CITY_KEY`,
  `DISTRICT_URL_BY_CITY_KEY`

Currently: `vaxjo, malmo, goteborg, stockholm, kalmar, norrkoping, uppsala`.

Free-text city input is intentionally not in the UI. Adding a new city is a
**code change + bake step** (next section).

## Adding a new city (dev-only workflow)

When the user asks "please add city X", do this end-to-end:

1. **Building data**: drop a building GeoJSON for the city into
   `frontend/assets/data/byggnad_<key>.geojson`. Source is up to you
   (Lantmäteriet, OSM, Overpass) — must be `FeatureCollection` with polygon
   geometries and one feature per building. Match the schema of the existing
   `byggnad_*.geojson` files (look at `byggnad_malmo.geojson` for reference).

2. **District boundaries**: drop a regions/DESO file into
   `frontend/assets/data/<key>_regso.geojson` (or whatever boundary set fits
   the city's country). Polygons with at least `Deso` / `Regso` / `name`
   property.

3. **Demographics**: drop `<key>_age_gender.json` into
   `frontend/assets/data/`. Same shape as `malmo_age_gender.json`.

4. **Bake POIs**: run

   ```bash
   .venv/Scripts/python.exe tools/bake_city_data.py --add <key> "City Name, Country"
   ```

   That writes `frontend/assets/data/cities/<key>/{meta.json,pois/*.geojson}`.
   POIs come from Overpass; the bbox comes from Nominatim. Both are external
   API calls — they must happen here, not at runtime.

5. **Wire the city into the frontend**: edit `frontend/assets/js/main.js`:
   - Add the key to `LOCAL_CITY_NAMES` (display name)
   - Add the building file path to `BUILDING_URL_BY_CITY_KEY`
   - Add the district file path to `DISTRICT_URL_BY_CITY_KEY`
   - Add the demographics path to `GENDER_AGE_POP_URL_BY_CITY_KEY` if applicable

6. **Make the bake permanent**: edit `tools/bake_city_data.py` and add the
   key + Nominatim query to the `CITIES` dict, so the next full bake
   includes it.

7. **Verify**: restart backend + frontend, pick the new city in the UI, run a
   fairness compute, confirm no network requests fire (check the browser's
   Network tab — no overpass-api.de, no nominatim.openstreetmap.org, no
   router.project-osrm.org).

## Re-baking existing cities

```bash
.venv/Scripts/python.exe tools/bake_city_data.py            # all cities, skip cached
.venv/Scripts/python.exe tools/bake_city_data.py --force    # all cities, refetch
.venv/Scripts/python.exe tools/bake_city_data.py --cities vaxjo --force
```

Re-bake when:
- The Overpass tagging conventions for a category change.
- You add a new POI category to `POI_QUERIES`.
- The city's bbox is wrong (use Nominatim manually to verify).

## OSRM and routing

OSRM is **not** called at runtime. The fairness backend
(`api/fairness_routes.py`) currently still has the OSRM code path, but the
production behavior should always fall through to Euclidean. If you bring
back road-distance fairness, the right architecture is to bake distance
matrices into `frontend/assets/data/cities/<key>/routing/` during city
addition (using a local OSRM instance), not to reintroduce live calls.

**Baked routing matrices ARE now consumed (added 2026-06-18).** The
`cities/<key>/routing/<mode>/<cat>.json` files (per building: `m` = network
metres to nearest 15 POIs, `v` = opportunity values) feed accessibility via
`frontend/assets/js/lib/routingMatrix.js`. `models/fairness.js` uses real
network distance (`ifCityNetworkDistanceForMode`, detour factor dropped) for
walk/cycle/drive instead of haversine. Buildings resolve to a matrix row by
exact `"lon,lat"` key (6 dp) with a nearest-key snap fallback (≤45 m) — the
pre-existing bake used a different centroid so exact match is ~81%; the snap
lifts coverage to ~100%. What-if ADDITIONS stay on the network model
(since 2026-08-29): an added POI / POI-hosting what-if building has no matrix row,
so it is scored as straight-line × the category's measured network/straight-line
ratio (`routingDetourFactor` in `routingMatrix.js`, audit definition) and merged
with the baked distances (nearest 3 of the union); mock buildings use the same
scaled straight-line. Only what-if REMOVALS (and real tag-matched building POIs)
still drop the category to haversine — the static matrix can't represent them.
Before this, adding any POI flipped its whole category to straight-line for every
building, so what-if before/after were two different models. `transit`
mode uses its own network (see above); `USE_TRAVEL_TIME` still gates live OSRM
only.

**What-if REMOVALS on the network (added 17 Dec 2026).** Matrices baked by the updated
`tools/bake_routing.py` also carry `"i"` = the index of each of the nearest 10 POIs in
`pois/<cat>.geojson` (`n: 10`). At runtime `routingWithoutRemoved` (routingMatrix.js) drops a removed POI's
entries, so the category STAYS on network distances (fairness.js `netCtx.removed`, serviceMixLens.js too);
only if fewer than 3 entries survive does that building use straight line × the measured detour. Categories
whose matrix has no `"i"` keep the old behaviour (removal -> haversine). So far re-baked with ids:
ALL 7 cities × all categories × walking/cycling/driving (17 Dec 2026, tools/rebake_ids.sh). Re-bake one with
`.venv/bin/python tools/bake_routing.py --cities <city> --cats <cat> --force` (needs the local OSRM servers:
`tools/osrm/run_osrm.sh`, Docker). `tools/update_routing_new_pois.py` does not track ids and drops `"i"`.

**Göteborg pharmacies = official register (17 Dec 2026).** `cities/goteborg/pois/pharmacy.geojson` is now
Läkemedelsverket's apoteksregister (CC BY 4.0), geocoded offline against OSM address points, plus OSM-only
pharmacies > 1 km from any register entry; distance/industrial units removed (93). OSM alone missed ~25 %.
The old OSM set is kept as `pharmacy_osm.geojson`. Pipeline: `tools/actassume/geocode_register.py`, `final_pharm.py`.

**Fixed before/after colour scale (17 Dec 2026).** `normalizeBenefitsToScores` (fairness.js) stores the p10..p95
ruler of the last run WITHOUT what-if edits (`FAIR_NORM_REF`, per city|mode|services|unit|tag) and reuses it for
runs WITH edits, so the same colour means the same access before and after. The Urban resident unit already
uses fixed classes.

## "Act or Assume?" (exact frontier of actions vs conceded assumptions; added 17 Dec 2026)

Entry under the Robustness tab (`#actAssumeEntry`), full view `#aaOverlay` (docked left, map live), Göteborg only.
Claim (N-1): every single closure of an unprotected pharmacy leaves at most X poorer residents with no pharmacy
within reach. Version axes (planner-facing): mode (walk / walk+GTFS transit), target 15–30 min, walking speed
5/4/3.5, poverty (DeSO income quartile / third / SCB RegSO area type 1–2), closure unit (pharmacy / centrum), X.
Actions: protect an existing pharmacy, add one at a vårdcentral (1177 list), add one at an SCB retail centre.
The backend MILP (`api/robustness/actassume.py`, scipy/HiGHS, exact) returns per k the minimal options to concede,
ALL equally cheap statements, and per version WHY the claim holds: true as is / made true by action / still
false / assumed away. View (`views/actAssume.js`, `assets/css/actassume.css`): ladder (rungs = k; action tokens
in fixed site columns joined across rungs; option chips per statement, dark = conceded by every statement),
frontier overview (all frames), version grid in the same 3-state code, map layers (protected / added sites,
worst remaining closure ✕ and the homes it strands, sole dependants of protected sites; hook in layers.js).
"Buy back": click a conceded chip -> re-solve with that option kept -> "refusing it costs N more actions".
Frames: `api/robustness/actassume_frames.json` (City walkers / VGR transit / whole space; PLACEHOLDERS written
before solving, until real planners confirm). Endpoints `/robustness/actassume/{meta,frontier,footprint}`.
Bake (dev only): `tools/actassume/` build_graph.py (walk graph, wide buffer) -> gtfs_extract.py (GTFS Sverige 2,
Tue 2026-11-10, arrive 10:30–11:15) -> care_v3.py (walk + transit minutes facility×home, candidates) ->
bake_model.py -> `cities/goteborg/actassume/{model.npz, meta.json}` (homes grouped exactly per scenario).
External inputs live in FAVE_novelty_notes/35_.../extdata_small (register, 1177, TAB6586, Handelsområden, GTFS).
Check: the N-1 numbers from FAVE's own OSRM matrices + synthpop match the bake within ~4 %
(Rymdtorget 15,742 vs 15,179 poor stranded; FAVE_novelty_notes/47_fave_internal_check).
`tools/local_osm_graph.py` walk filter now keeps `highway=cycleway` with foot=yes/designated/permissive (Swedish
shared paths; without it Stockholm's walk graph split in two). Walk 2SFCA bakes made via the local pbf predate it.

## Public transport ("transit") accessibility mode

`transit` is a travel mode alongside walking/cycling/driving in the fairness
"Mode" dropdown. Unlike the others (which use the speed/factor gravity model in
`config.js`), transit uses a **baked stop network**, honoring the no-runtime-API
rule:

- Source data: EpiCity transit data under
  `frontend/assets/data/cities/<key>/epicity/` (`transport_infra.json` stops,
  `transport_schedule.json` lines/trips). Ported from EpiCity (see
  `epicity_engine/`).
- Bake: `tools/bake_transit_network.py` → `cities/<key>/transit/network.json`
  (stops + stop→stop in-vehicle time matrix + per-stop boarding wait). It adds
  walking-transfer edges between stops within 150 m (EpiCity stops aren't
  deduped by location, so hubs must be linked to enable transfers). Re-bake all
  7 cities with `python tools/bake_transit_network.py`.
- Runtime: `frontend/assets/js/lib/transit.js` loads the network and
  `models/fairness.js` computes transit travel time =
  access walk → nearest stop + boarding wait + matrix in-vehicle time + egress
  walk → POI. A trip is the FASTER of that and walking (straight line ×
  `ROUTING_DETOUR_DEFAULT` 1.3 at 5 km/h); with no usable stop path (>1500 m from
  a stop, or no route) it is a walk (fix 2026-11-27, also in `lib/modeGain.js`).
  The old fallback — the 18 km/h transit speed model — let buildings with no
  bus "ride" faster than walking (1.5-min grocery trips in Stockholm, ~42% of
  residents >1500 m from an EpiCity stop). Only cities without a baked network
  still use the per-mode speed model. The 2SFCA transit bake has no fallback
  (no stop path = no access), so it was not affected. To register a mode, see the maps in `config.js`,
  the `#fairnessTravelMode` `<select>` in `index.html`, `normalizeTravelMode()`
  in `fairness.js`, and `DEFAULT_SPEED_MPS` in `api/fairness_routes.py`.

## 2SFCA supply-to-demand accessibility (companion metric)

A **network-accurate Enhanced 2-Step Floating Catchment Area (E2SFCA)** layer,
added 2026-06-18 as a *companion* to the headline gravity model. The gravity
model answers "how close are opportunities"; 2SFCA answers "how much supply is
actually available to me once everyone else competing for it is accounted for"
(supply-to-demand crowding). Both are network-accurate — no straight-line.

- Bake: `tools/bake_access2sfca.py` (uses OSMnx 1.9.3 — bake-time only, honoring
  the no-runtime-API rule). Per city/mode it builds a real OSMnx graph
  (walk/bike/drive), snaps POIs + building centroids to nodes, runs single-source
  Dijkstra from each POI (POIs are few), and computes two-step E2SFCA with a
  Gaussian decay `W(d)=exp(-d²/(2σ²))`, `σ=catchment/3`. Demand `P_i` mirrors
  `epicityDemographics.js`: each DESO's population distributed across its
  residential buildings (`andamal1`=`Bostad…`) by floor area. Capacity `S_j`
  from POI `beds`/`capacity` tags else 1 (mostly uniform → relative 2SFCA).
  Output `cities/<key>/access2sfca/{index.json,<mode>.json}`: `index.json` holds
  the shared building-coordinate key array; each `<mode>.json` has per category a
  sparse `a:[[bldgIdx,A_i],...]` plus per-POI crowding `R_j`. Re-bake one city
  with `python tools/bake_access2sfca.py <city>` (big metros are slow — driving
  graphs are large). Catchments per category scale by mode (walk×1, cycle×3,
  drive×8).
- **transit mode (added 2026-06-24)** uses the baked stop network
  (`transit/network.json`), NOT an OSMnx graph — so `--modes transit` is fast (no
  graph build). `bake_transit_mode` mirrors `lib/transit.js` exactly: a
  building→POI trip = access-walk (≤1500 m to nearest 3 stops, 5 km/h) + boarding
  wait + in-vehicle (stop→stop matrix) + egress-walk, then converts the minutes to
  *effective metres* at the 5 km/h reference walking speed (`time_min × 83.33`).
  Those effective metres feed the SAME Gaussian decay + per-category catchments
  with `factor 1.0`, i.e. transit gets the same time budget as walking (just more
  geographic reach) — the same equal-time-budget logic the walk/cycle/drive
  factors encode. Output schema is identical (`transit.json`). `index.json`'s
  `modes` list is UNIONed with what's on disk, so `--modes transit` doesn't drop
  the other three. Cities without a transit network skip transit silently.
- Runtime: `frontend/assets/js/lib/access2sfca.js` loads index + mode file,
  joins buildings by `"lon,lat"` coordinate snap (≤45 m — runtime building set is
  filtered to ~45.7k vs the bake's ~50.3k, so featIdx can't be used). Raw A
  values scale inversely with each category's total demand, so they're NOT
  comparable across categories; the consumer normalises **per category**
  (log1p + robust p10..p95 clamp) to 0..1 provision, then combines by mean for an
  overall score. `views/inspector.js` `setBuildingSelection` attaches it async
  (mode follows `#fairnessTravelMode`, including `transit` via `transit.json`;
  unknown modes fall back to walking) and renders
  "Supply provision (2SFCA · <mode>)" + a per-category breakdown. When the travel
  mode changes, `state.js` calls `faveInspector.notifyTravelModeChanged()` so the
  open inspector re-fetches the new mode's provision immediately (it used to only
  refresh on the next map hover). It does NOT feed the Gini/headline number —
  purely an inspector companion (priority-zone use is a future step).

## Demographic fairness weighting (EpiCity SCB data)

Per-DESO socioeconomics shape the fairness/Gini model so under-served, high-need
areas read as more unfair (closer to how planners assess equity):

- Bake: `tools/bake_demographics.py` → `cities/<key>/demographics/deso.geojson`
  (DESO polygons + pop, income, child_frac, elder_frac, dependency, and a
  composite `needZ` = 0.65·z(−income) + 0.35·z(dependency)). Source is EpiCity
  SCB data under `cities/<key>/epicity/` (`deso.json`, `deso_income.json`,
  `deso_gender.json`). Baked for all 7 cities.
- Runtime: `frontend/assets/js/models/epicityDemographics.js` loads it, maps each
  building to its DESO (point-in-polygon, bbox-accelerated), and exposes
  `epiBuildingNeedMap` (needZ) + `epiBuildingPopMap`. `models/fairness.js` applies
  `socioWeight = needWeightFromZ(needZ, EPI_SOCIO_STRENGTH)` (default 0.5, on by
  default) in the benefit product. Effect on Växjö walking: Gini 0.061 → 0.130.
- KNOWN ISSUE (found 2026-11-22): multiplying the BENEFIT by socioWeight (>1 in
  deprived DeSOs) makes deprived, poorly served areas look BETTER served
  (Stockholm grocery: most deprived fifth of DeSOs 0.78 → 1.39 of the city mean);
  Gini rises only from the added spread. demandWeight has the same structure, and
  the original index counts every non-accessory building once, including the
  zero-resident buildings outside the kommun (Malmö/Göteborg/Stockholm extracts).
- "Inequality counted per" control in the top bar (shell.js; branch
  fix/clean-equity-model; state `fairCleanEquity`, `setInequalityUnit`):
  DEFAULT = "Urban resident" since 29 Nov 2026; "Building" is kept as the original
  paper index for comparison.
  "Building" = original index above (unchanged). "Urban resident" = new index:
  per building, for each selected service, travel time (nearest-facility network
  metres / mode speed; transit = stop-network time; `travelMinutesFromDistOut`)
  divided by the TARGET time (`serviceTargetMin`; since 17 Dec 2026 ONE target for all services,
  15 min, `SERVICE_TARGET_MIN_UNIFIED` in config.js, cited to the x-minute-city literature + Trafikanalys
  10/20-min levels; any POI slider sets all services; api/robustness/config.json `target_min` must match);
  ONE service selected: value = time / target (legend in minutes); SEVERAL: value = number of selected services beyond target (no route counts as beyond), 5 classes with step ceil(n/5) (`missedClassLevel`). Non-compensatory either way. Weighted by
  synthetic residents of URBAN DeSOs (SCB code letter C; what-if mock buildings
  use `__mockCapacity`). GE(2)/Gini resident-weighted on that ratio; CI =
  −concentration index of it by DeSO income (> 0 = access favours richer, same
  sign meaning as the Building unit's CI on benefits). Headline box: one service "Within target" (% residents); several "Beyond target" (mean count of n). Map:
  fixed classes `TRAVEL_TIME_CLASSES` (≤½, ≤1, ≤1.5, ≤2, >2 × target); `fair.score`
  holds the class level so colorFromScore gives the class colour; uncounted
  buildings get `fair.uncounted`, draw `FAIR_UNCOUNTED_COLOR` (near background)
  and lie flat. Legend (vertical list in words, tab renamed "Access", scale row hidden, "Not counted" entry), headline box, slider modes live in views/travelTimeLegend.js; inspector shows minutes vs target per service (renderTargetBars). Weighted Gini/GE/CI helpers
  match the Python port in ~/Projects/FAVE_novelty_notes/scripts to 6 decimals.
## Models x measures (the "2x2", 18 Dec 2026)

- Building unit: BOTH access models report the same three measures on the same orientation (access, higher =
  better) over every non-accessory building once: GE(2), Gini and CI (by DeSO income). Distance model: access =
  threshold score s_i (scoreFromTimeSeconds, t_ideal/t_max per category); Gravity: normalised benefit. Before,
  the Distance side panel showed a Gini of LACK (1 - s) and no CI, so model and measure effects were confounded
  (TVCG R2). `refreshCurrentInequalityFromFeatureScores` does the Distance side; `computeIfCityFairness` Gravity.
- Urban resident unit = travel time vs the 15-min target; it does not use the access model and always runs on the
  Gravity path. Choosing Distance switches the unit to Building (`syncFairnessModelButtons`, shell.js handler).
- Distance model, several services: building score = WEIGHTED MEAN of the per-service scores (sum w_c s_c / sum w_c,
  POI weight sliders). Until 18 Dec 2026 it was the MAX over services (weights ignored; one nearby service = fully
  served; Vaxjo walk, all 10: mean access 0.948 -> 0.511, GE(2) 0.018 -> 0.089). Both copies fixed
  (fairness.js computeFairnessWeighted, popupView.js recomputeFairnessMixFromPOIs). Known limitation: the Distance
  model picks the nearest POI by straight line, then routes to it (Gravity uses the baked network distances).
- F = "Mean access" (strip, inspector, DR, district popup): mean s_i over non-accessory buildings (accessory
  buildings were counted before 18 Dec). A level, not inequality. Renamed state vars: `currentGE2` (was the
  misnamed currentCategoryGini) and `currentGini` (was currentCategoryGiniTrue).

## Services view (every service x travel mode at once; branch feature/service-mix-lens)

Legend tab **Services** (`mapColorVar === 'servicemix'`), a lens like Supply/Priority.
- `lib/serviceMixLens.js`: per counted building (synthetic residents > 0, urban DeSO —
  same rule as the Urban resident unit) stamps `props._smx = [walk, transit, cycle, drive]`
  bitmasks over `SMX_CATS` (bit = nearest facility within `serviceTargetFor(cat)`), using
  FAVE's own `ifCityAccessibilityForBuilding` + `travelMinutesFromDistOut` (baked routing
  matrices, transit stop network, what-if additions). Cached per city + targets +
  `changeLogTick`; it swaps the global ROUTING matrices per mode and restores the active
  mode afterwards. Districts = RegSO (`props._smxDist`, names from `districtFC`).
  Map colour: number of applied services missed (same 5 classes as Urban resident), or
  "Main barrier" = the missed service ranked first by the district's Shapley attribution
  (`smxShapley`: order-free split of the share missing >= 1 applied service).
- `views/serviceMixPanel.js` + `assets/css/servicemix.css`: right panel (services in build
  order, mode buttons with city shares, Play = add one at a time with a pulse on homes that
  lose a service, resident-group icon bars, IF-City-style group x service matrix, pinned
  district comparison with main-barrier bar, build-up chart, edit log).
  Group rows under "Who reaches all selected services" are buttons (`smxState.group`):
  the map keeps colour + height only on homes where that group lives AND misses >= 1
  applied service (rest pale/flat, homes without the group faint grey), and the panel
  lists districts by number of that group's people missing a service
  (`smxAffectedDistricts`, absolute counts + share of the district's group); a row pins it.
  The Services map follows FAVE's Scale buttons (`smxScaleLevel`): buildings = per-home
  colours (group highlight above); meso = H3 hexagons, districts = districtFC, both
  coloured by people of the chosen group (Everyone if none) who miss >= 1 applied service
  (`smxAreaCounts`, 5 absolute classes, step = nice number <= max/5, per group), via
  hooks at the top of `districtOverlayColor` / `mezoOverlayColor` (overlays.js; smxTick in
  their updateTriggers). District click at district scale pins (`smxPinDistrictCode`).
  Why areas: child/elder shares are SCB district values spread synthetically over homes
  (every home > 0), so per-home group maps mark the same homes for Everyone/Children/Older.
  Panel opens with the 4 everyday services unless the user ticked a subset of POIs
  (FAVE ships with all ticked; all 10 by walk = ~0%). Percent shows <1% / >99%. A map click in this
  view pins/unpins the home's district (`smxHandleClick`, hooked at the top of
  `handleClick`); unpinned buildings grey out and lie flat, the map flies to the pins.
- Hooks: `views/layers.js` (colour precedence 4a1, elevation, transitions only while
  active, `smxTick` triggers), `lib/supplyProvisionLens.js` (`setMapColorVar` enter/leave,
  legend owner, help text), `views/shell.js` (tab), `index.html` (scripts + css).

## Reason Grid / robustness view (branch feature/reason-grid; replaces the Compare tab)

Inspector tab **Robustness** = short summary + "Open Reason Grid" button, which opens a
full-screen view ported from the prototype page (FAVE_multiverse/app/grid.html, same d3 drawing).
Every reasonable version (spec) of the fairness model is one grid cell (1,728 = mode 4 x
bundle 3 x measure 8 x weights 2 x need 3 x unit 3; unit 'district' is implemented but off by
default, add it in config for 2,304); dark = the verdict is true. Shows exact minimal reasons (ASP), two planners' frames (certain / never /
depends), FAVE's current setting as the ★ cell, smallest flip from it, smallest
concession, council agenda. Port of ~/Projects/FAVE_multiverse (reproduces its numbers exactly).
- **Config, not code:** `api/robustness/config.json` holds decisions, options, labels,
  verdict rules (worst share, beyond-target threshold, prorich index, what-if index +
  `min_rel_change`), beliefs, planner frames (PLACEHOLDER until real planners answer) and
  layout rules. Change it + restart the backend; nothing else needed.
- Bake: `python tools/bake_robustness.py [city...]` -> `cities/<key>/robustness/inputs.npz`
  (nearest-3 network metres per mode/category from the routing matrices, transit minutes on
  the stop network, synthpop pop/income/needZ/DeSO, per-category detour factor). ~1 min all 7.
- Backend `api/robustness/`: `model.py` (all specs + verdicts, cached per city: Växjö 1.6 s,
  Stockholm 8.3 s first call), `reason.py` (clingo: status, minimal reasons, flips, debate;
  `python -m api.robustness.reason <city>` runs the brute-force selftest), `layout.py` +
  `grid_asp.py` (grid order so each reason is one block), `decide.py` (concession, agenda),
  `routes.py` (`/robustness/meta|baseline|scenario|status|grid|explain|concede|agenda`).
  Needs `clingo==5.8.3` (local solver, no network).
- Verdicts: `worst` (DeSO in bottom 20 %), `beyond` (absolute: DeSO mean time/target > 1;
  need and measure do not enter it), `prorich` (CI > 0), `whatif` (index after <= before x
  (1 - min_rel_change)). What-if: added POIs = straight line x routingDetourFactor merged with
  the baked distances; edited buildings remove POIs within 50 m and that category falls back
  to straight line x detour (same limits as FAVE's runtime).
- Unit `district` (optional) = each DeSO counts once in the city indices (DeSO scores
  resident-weighted). Beliefs whose options are switched off are dropped automatically.
  `layout.plain` in config = the prototype's plain order.
- Frontend `views/reasonGrid.js` + `assets/css/reasongrid.css`; hooks in `views/inspector.js`
  (tab refresh, building click -> its DeSO) and `lib/state.js` (unit change). FAVE's setting ->
  spec mapping is in `faveSetting()`: bundle and measure are the NEAREST version (flagged);
  it is the ★ cell. Full view = `#rgOverlay` (Esc closes); needs the global `d3`.
- **Grid ↔ map linking (the technique claim, added 11 Dec 2026).** `#rgOverlay` docks LEFT
  (62vw); FAVE's map stays live on the right (map padded with `easeTo`). `/robustness/districts`
  sends, per DeSO, the verdict of EVERY version as a hex bitset (worst + beyond), so the browser
  colours the map for any version set instantly: default = planners' certainty per DeSO
  (both / only A / only B / possible / never); hover a cell / reason / agenda vote = share of
  those versions that flag each DeSO. Layer `reason-grid-deso` (deso.geojson) is injected in
  `views/layers.js updateLayers()`; rural DeSOs (code letter ≠ C) drawn faint. Map click on a
  DeSO = statement for that district. Grid cell click = `applyToFave()`: sets travel mode,
  services (bundle → `.poi-check`), counting unit, one debounced recompute; the DeSO layer shows
  the exact version (measure / need / weights FAVE can't express are listed in the panel).
- **Population = FAVE's** (config `population`): only urban DeSOs (code letter C) outside the districts
  FAVE drops (`exclude_districts` must match `EXCLUDED_DISTRICTS` in `models/districts.js`), so the map and
  the indices cover the same residents as FAVE (Växjö: 39 DeSOs, the 7 dropped rural districts are gone).
- **Map glyphs (11 Dec 2026, replaces the DeSO fill colour):** every district carries a small copy of the
  grid in the SAME layout (same position = same version; dark = district flagged in that version), drawn on
  a 2D canvas `#rgGlyphCanvas` in the map container (no fill colour, FAVE's fairness colours stay). Zoom:
  full (1–2 px per version) or coarse (leading decisions per axis, shade = share); greedy no-overlap
  placement, largest population first. Only districts flagged in >= 1 version get a box; never-flagged =
  hollow ring, no room = small orange dot. One colour only (the grid's "true" orange on near-white; planner
  frames stay in the big grid). Key in the map corner (`#rgMapKey`, `renderMapKey`); tooltips show the RegSO
  name. Grid hover/reason/vote → same versions lit/outlined in every glyph; glyph hover → version outlined in
  the grid (`markGridCells`); glyph click → statement for that district + run that version in FAVE.
  Planner wording: "always true / always false / depends on other choices — in N versions A accepts".
- **Map selection → statement → exact reasons:** "Select districts on the map" (lasso) or shift+click
  glyphs → `concl.deso` = list of codes; backend `conclusion_vector` = ALL of them flagged (`match:'any'` =
  at least one), so every reasoning endpoint (reasons, flips, concession, agenda) works on the selection.
- `/robustness/shared_layout` = one grid order for the city verdict + all districts certain for
  a planner (ASP, ~40–65 s first time per city+frames; cached in `api_data/robustness/`). The UI
  switches to it when ready, so the grid does not reshuffle between statements. Cells never go
  below 11 px so every level keeps a text label (the grid scrolls instead).
- **Study conditions** (`?rg=grid|ordered|list`, `?study=1` hides the switch + Layout box and
  locks the order): `grid` = Reason Grid; `ordered` = same solver order, baseline tools, no reason
  blocks/frames (separates layout from encoding); `list` = baseline (plain order, filter per
  decision, "show A/B accepts", reasons table; row hover fades other cells, row click filters).
  Same statements, map link, text facts and 8 reasons in all three. `faveReasonGrid.exportLog()`
  downloads the interaction log. Design + reviewer confounds: FAVE_novelty_notes/34_study_baseline_11dec.md.
- Key figure: `python tools/figures/key_figure.py [city deso] [--shared] [--concession]` → PDF/PNG/JSON
  in `api_data/figures/`; case search `tools/figures/find_key_case.py`.

## Cartoon 3D map (tree button in the top bar; added 17 Dec 2026, Växjö only so far)

`views/cartoonMap.js` (`window.faveCartoon`): swaps the MapLibre style for an empty one (CSS sky gradient on
`#mapContainer`) and deck.gl draws a pale land plane, pale nature/water (`cartoon/ground.geojson`), outlined roads
(`cartoon/roads.geojson`) and low-poly trees (`cartoon/trees.json`, forests + parks > 2500 m², 70/50 m apart, fading
out 5–12 km from the centre). Buildings keep FAVE's colours (near-white when uncoloured, `plainBuildingColor`), get a
soft material + LightingEffect and subtle shader windows/doors that fade out when zoomed out (`buildingExtensions`).
Hooks: `views/layers.js` (layersBelow/layersAbove, material, extensions), `lib/helpers.js`, `views/shell.js` (button).
Nature colours must stay pale: the fairness ramp itself uses greens/blues. Bake (dev only, local OSM pbf + osmium):
`.venv/bin/python tools/cartoon/bake_cartoon.py vaxjo 14.45 56.70 15.17 57.10 14.45 56.70 15.17 57.10`
(other cities need their building file in `BLDG` and a centre in `CENTER`). Rejected earlier: vector PMTiles basemap,
aerial photos, gable roofs, dense windows, saturated greens, trees in every green patch.

**Data version for cached fetches:** routing matrices and baked POIs are fetched with `cache:'force-cache'`; bump
`ROUTING_DATA_VERSION` (lib/routingMatrix.js) after any re-bake, or browsers keep the old files.

## Synthetic per-building population (EpiCity dasymetric model)

The demand side of fairness/2SFCA needs residents *per building*, but SCB only
publishes population per DESO. We GENERATE a synthetic per-building population the
way EpiCity does — a dasymetric (areal-interpolation) model — using only repo
data, so it covers every residential building and has no external dependency.

- Bake: `tools/bake_synthpop.py` → `cities/<key>/synthpop/buildings.json`. For
  each `byggnad` footprint: classify residential from Lantmäteriet `andamal1`
  (`Bostad;…`; `Komplementbyggnad`/other carry no residents), assign an EpiCity
  land-use zone (RES_LO/MED/HI) from typology + storeys (storeys from `height_m`
  where present — only the vaxjo extract has it — else a per-typology default),
  and a capacity weight `floor_area / density` (`density` = m²/person per zone:
  35/22/14, from `epicity_engine/osm.py` `_DENSITY_M2`). Then each DESO's real
  SCB `pop` (from `demographics/deso.geojson`) is distributed across that DESO's
  residential buildings in proportion to capacity weight, largest-remainder
  rounded so the per-DESO total is reproduced EXACTLY. Per-building income/needZ
  are synthesized as a mean-preserving lognormal around the DESO mean, and the 7
  demographic shares (`ch`=child, `el`=elder, `dp`=dependency, `he`=higher-ed%,
  `nt`=NEET%, `iss`=income-support%, `ml`=male) are SYNTHESIZED per building too —
  LOGIT-normal sample `sigmoid(logit(p) + σ·z)` with σ = binomial logit-scale SE
  `sqrt(1/(N·p(1-p)))` (bigger buildings sit tighter on the DESO mean), then a
  single logit shift makes the pop-weighted mean reproduce the DESO value exactly.
  The sigmoid keeps every value strictly inside (0,1) — NOTHING piles up on the
  0/1 boundary (an additive-Gaussian+clamp version stacked ~24% of small houses
  on 0, which read as one fat line on the PCP floor). Output is parallel
  arrays `{k,pop,lv,ar,zn,inc,nz,de,ch,el,dp,he,nt,iss,ml}` keyed by
  `turf.centroid` "lon,lat" (6 dp). Re-bake all 7 with
  `python tools/bake_synthpop.py` (~25 s).
- This REPLACED the old NN-transfer-from-`city.json` version. `city.json` (an
  OSM building set) is not in the repo, so that bake couldn't reproduce and it
  stranded ~20% of residents (>SNAP_M from a footprint). The dasymetric model
  needs no `city.json`. Coverage: malmo/goteborg/stockholm/kalmar/norrkoping =
  100% of DESO population placed; vaxjo 86% / uppsala 88% — the shortfall is
  purely rural kommun DESOs that lie OUTSIDE the city building extract (`meta`
  records `desos_covered`, `uncovered_pop`). City totals match real populations
  (e.g. stockholm 999k, goteborg 613k, malmo 368k).
- Runtime: `frontend/assets/js/lib/synthpop.js` loads it, joins to buildings by
  `"lon,lat"` key (exact; ≤45 m snap fallback), stamps `__synthPop/__synthIncome/…`
  and builds `synthBuildingPopMap`. `models/fairness.js` and `models/equityGroups.js`
  use that map as the PRIMARY demand weight (`demandWeight = log1p(pop)` clamped
  0.5–5.0), falling back to `epiBuildingPopMap` (DESO-over-residential) then the
  vaxjo SCB map. Also feeds the inspector + PCP synthetic axes (`drView.js`).
- The 7 synthetic demographic shares are stamped per building (`__synthChild`,
  `__synthElder`, `__synthDependency`, `__synthHigherEd`, `__synthNeet`,
  `__synthIncomeSupport`, `__synthMale`) via `synthpop.js` `SYN_DEMO`. The
  building-mode PCP demographic axes (`drView.js` `PC_BUILDING_DEMO_AXES`, labeled
  "(synthetic)") read these, so they vary building-by-building (~thousands of
  distinct values) instead of the old ≤53 DESO bands. Hex/district aggregates
  pop-weight the per-building values, recovering ~the DESO mean. NB these shares
  are a synthetic spread for visualization, NOT measured per-building data — the
  only real signal at this resolution is SCB's DESO share (the preserved mean).

## Local dev (running the app)

Three services, three terminals (or background processes):

```bash
# Backend
.venv/Scripts/python.exe -m uvicorn api.server:app --host 127.0.0.1 --port 8001 --reload

# Frontend (from repo root)
cd frontend && python -m http.server 5500

# LLM daemon (auto-starts on Windows install; otherwise:)
ollama serve
```

App: http://127.0.0.1:5500/index.html. Health: http://127.0.0.1:8001/health.

## Layout

```
api/                           FastAPI backend
  server.py                    Routes + job pipeline (uses Overpass — see "Hard rule" above; this path is being phased out)
  fairness_routes.py           Distance/search endpoints (Euclidean is the runtime path)
  llm_routes.py                Ollama-only LLM proxy
  ebm_service.py               Explainable Boosting Machine training endpoint
api_data/                      Runtime artifacts (job outputs, static dirs). Not source.
frontend/
  index.html                   Single-page app shell (1330 lines — split candidate)
  assets/
    js/                        Frontend code (main.js is being broken up — see below)
    data/                      All bundled data. Nothing fetched from a remote host belongs anywhere else.
    data/cities/<key>/         Per-city baked artifacts (meta + POIs)
tools/
  bake_city_data.py            One script that hits external APIs. Run it during dev only.
```

## Frontend code organization

The original 16k-line `main.js` has been split into ~30 classical-script
modules under `frontend/assets/js/`:

```
lib/        config.js cityPaths.js poi.js visuals.js poiAtlas.js
            helpers.js drEncoders.js state.js utils.js
models/     changeHistory.js cityLoader.js districts.js fairness.js
            history.js loaders.js summarize.js
views/      drSpinner.js drView.js equity.js layers.js overlays.js
            poiMarkers.js popupView.js sidePanel.js
            whatIfMockBuildings.js yearHighlight.js
controllers/ apiClient.js drFeatureMode.js interaction.js
            llm.js mapLasso.js
main.js     5-line stub; load order is enforced in index.html
```

When you edit, **put new code in the appropriate module**, not in main.js.

**Load order matters.** The files are classical scripts (not ES modules), so
top-level `let`/`const` declarations are shared across `<script>` tags in
the same Realm. The order in `index.html` is: lib → models → views (with
drView near the end of the views block) → controllers → main.js → post-main
wrappers (drFeatureMode, history, llm, equity). If you add a new file, slot
it where its dependencies are already declared.

**State lives in `lib/state.js`.** That includes the `DOMContentLoaded` boot
handler — it ended up there because it was inside the original "Global
state" section. Long term this should move to a thin `app.js` entry point.

**Dead code:** `controllers/apiClient.js` and `models/loaders.js`'s
`loadCityOSM` are leftovers from the OSM-API source mode that was removed.
Don't extend them; if road-distance routing is ever needed, the right
architecture is to bake matrices via a `tools/` script (see "OSRM and
routing" above).

## Pinned versions / Python

The backend venv uses Python **3.10** (not 3.14) because pinned deps
(`numpy==2.0.2`, `osmnx==1.9.3`) lack 3.14 wheels. Recreate with
`py -3.10 -m venv .venv` if needed.
