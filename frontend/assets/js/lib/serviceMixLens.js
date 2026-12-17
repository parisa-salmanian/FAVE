// serviceMixLens.js — "Services" map view (legend tab next to Fairness / Supply /
// Mismatch / Priority): every service × every travel mode, for every building, at
// once, so a planner never has to flip maps and remember them.
//
// Per counted building (synthetic residents > 0, URBAN DeSO — same rule as the
// "Urban resident" unit) and per travel mode (walking, transit, cycling, driving)
// we stamp props._smx = [maskWalk, maskTransit, maskCycle, maskDrive], one bit per
// service in SMX_CATS: bit set = nearest facility within that service's target
// time (serviceTargetFor, the POI sliders). Travel time comes from FAVE's own
// model — ifCityAccessibilityForBuilding + travelMinutesFromDistOut, with the baked
// routing matrices / transit stop network and what-if additions — so the numbers
// match the Fairness view for the same mode. Computed once per city + targets +
// what-if change, then everything below (map colour, panel, Play) is instant.
//
// Map colour ("Services missed"): number of APPLIED services (ticked, and up to the
// Play step) the building's residents cannot reach in time by the chosen mode,
// on the same 5 classes/colours as the Urban resident legend (missedClassLevel).
// "Main barrier": colour of the service that blocks this home, chosen by the
// district's order-free attribution (Shapley value of each service in the share
// of residents who miss at least one applied service; see smxShapley).
//
// Pinned districts (click a building in this view): the rest of the city greys
// out and lies flat, so 1-4 districts can be compared in the panel
// (views/serviceMixPanel.js).

const SMX_CATS = ['grocery', 'kindergarten', 'school_primary', 'healthcare_center', 'pharmacy',
                  'school_high', 'dentistry', 'veterinary', 'hospital', 'university'];
const SMX_MODES = ['walking', 'transit', 'cycling', 'driving'];
const SMX_MODE_LABEL = { walking: 'Walk', transit: 'Transit', cycling: 'Bike', driving: 'Car' };
const SMX_CAT_LABEL = {
  grocery: 'Grocery', kindergarten: 'Kindergarten', school_primary: 'Primary school',
  healthcare_center: 'Health centre', pharmacy: 'Pharmacy', school_high: 'Upper secondary',
  dentistry: 'Dentist', veterinary: 'Vet', hospital: 'Hospital', university: 'University',
};
// Categorical service colours (Main barrier view + panel bars).
const SMX_CAT_COLOR = {
  grocery: [230, 159, 0], kindergarten: [240, 120, 90], school_primary: [0, 158, 115],
  healthcare_center: [204, 71, 120], pharmacy: [140, 80, 190], school_high: [86, 180, 233],
  dentistry: [120, 130, 140], veterinary: [160, 120, 90], hospital: [213, 60, 50], university: [60, 90, 180],
};
const SMX_REACH_ALL_COLOR = [200, 214, 206];

let smxTick = 0;                   // bump to invalidate the layer colour cache
let smxData = null;                // { sig, fc, counted:[featIdx], byDeso:Map, lowInc, highInc }
let smxBusy = false;
const smxState = {
  mode: 'walking',
  order: SMX_CATS.slice(),         // build order (Play adds services in this order)
  selected: new Set(['grocery', 'school_primary', 'healthcare_center', 'pharmacy']),
  step: null,                      // null = all selected; k = first k selected (Play)
  pins: [],                        // district (RegSO) codes, max 4
  colorBy: 'missed',               // 'missed' | 'barrier'
  group: null,                     // null | SMX_GROUPS id: map shows where that group misses services
  pulseUntil: 0,
};

function serviceMixActive() { return typeof mapColorVar !== 'undefined' && mapColorVar === 'servicemix'; }
function smxSelectedInOrder() { return smxState.order.filter(c => smxState.selected.has(c)); }
function smxApplied() {
  const s = smxSelectedInOrder();
  return smxState.step == null ? s : s.slice(0, smxState.step);
}
function smxMaskOf(cats) { let m = 0; for (const c of cats) m |= 1 << SMX_CATS.indexOf(c); return m; }
function smxPopcount(x) { let n = 0; while (x) { x &= x - 1; n++; } return n; }
function smxModeIdx(mode) { return Math.max(0, SMX_MODES.indexOf(mode || smxState.mode)); }
function smxCounted(p) { return !!(p && Array.isArray(p._smx)); }
function smxMissedMask(p, mode) { return smxMaskOf(smxApplied()) & ~p._smx[smxModeIdx(mode)]; }

// ---------- compute per-building masks with FAVE's own travel-time model ----------
function _smxIsUrbanDeso(d) { return typeof d === 'string' && d.length > 4 && d[4] === 'C'; }

async function smxEnsureCodes(onProgress) {
  if (typeof baseCityFC === 'undefined' || !baseCityFC?.features?.length) return false;
  const city = (typeof routingCurrentCity === 'function') ? routingCurrentCity() : '';
  const sig = `${city}|${SMX_CATS.map(c => serviceTargetFor(c)).join(',')}|${typeof changeLogTick !== 'undefined' ? changeLogTick : 0}`;
  if (smxData && smxData.sig === sig && smxData.fc === baseCityFC) return true;
  if (smxBusy) return false;
  smxBusy = true;
  try {
    if (typeof ensureEpicityDemographics === 'function') { try { await ensureEpicityDemographics(); } catch {} }
    if (typeof ensureSynthpop === 'function') { try { await ensureSynthpop(); } catch {} }
    const feats = baseCityFC.features;
    const counted = [], cent = [];
    for (let i = 0; i < feats.length; i++) {
      const p = feats[i].properties || {};
      delete p._smx;
      if (!(p.__synthPop > 0) || !_smxIsUrbanDeso(p.__synthDeso) || p.__whatIfMock) continue;
      let c = null; try { c = turf.centroid(feats[i]).geometry.coordinates; } catch {}
      if (!c) continue;
      counted.push(i); cent.push(c);
    }
    // POIs per service — mirrors computeIfCityFairness: fetched POIs minus what-if
    // removals, plus what-if additions (__extra), deduped.
    const fetched = await Promise.all(SMX_CATS.map(cat => fetchPOIs(cat, baseCityFC)
      .then(fc => ({ cat, fc })).catch(() => ({ cat, fc: { features: [] } }))));
    const catToPOI = {}, removalCats = new Set(), removedIdx = {};
    for (const { cat, fc } of fetched) {
      const f = (typeof filterFetchedPOIsForWhatIf === 'function') ? filterFetchedPOIsForWhatIf(fc?.features || []) : (fc?.features || []);
      if (f.length < (fc?.features?.length || 0)) {
        removalCats.add(cat);
        if (typeof routingRemovedSet === 'function') removedIdx[cat] = routingRemovedSet(fc.features, f);
      }
      catToPOI[cat] = f.map(p => ({ c: p.geometry.coordinates, name: p.properties?.name || '', v: ifCityOpportunityWeightFromPOI(cat, p) }));
    }
    const whatIf = (typeof collectWhatIfPOIsByCat === 'function') ? collectWhatIfPOIsByCat(SMX_CATS) : {};
    Object.entries(whatIf || {}).forEach(([cat, items]) => { (catToPOI[cat] ||= []).push(...items.map(it => ({ ...it, v: 1, __extra: true }))); });
    const bPOIs = (typeof collectBuildingPOIsByCat === 'function') ? collectBuildingPOIsByCat(SMX_CATS, { includeWhatIf: true }) : {};
    Object.entries(bPOIs || {}).forEach(([cat, items]) => { (catToPOI[cat] ||= []).push(...items.map(it => ({ ...it, v: 1, __extra: !!it.whatIf }))); });
    for (const cat of SMX_CATS) catToPOI[cat] = dedupeIFCityPOIs(catToPOI[cat] || []);

    const masks = counted.map(() => [0, 0, 0, 0]);
    const total = SMX_MODES.length * counted.length;
    let done = 0;
    for (let mi = 0; mi < SMX_MODES.length; mi++) {
      const mode = SMX_MODES[mi];
      let netCtxBase = null, transitReadyFlag = false;
      if (mode === 'transit') {
        if (typeof ensureTransitNetwork === 'function') { try { await ensureTransitNetwork(); transitReadyFlag = transitReady(); } catch {} }
      } else if (typeof ensureRoutingMatrices === 'function') {
        try {
          await ensureRoutingMatrices(undefined, mode, SMX_CATS);
          const netCats = new Set(SMX_CATS.filter(c => routingHasCat(c)
            && (!removalCats.has(c) || (typeof routingHasIds === 'function' && routingHasIds(c)))
            && !(bPOIs[c] || []).some(it => !it.whatIf)));
          let extras = null, detour = null;
          for (const c of netCats) {
            const ex = (catToPOI[c] || []).filter(p => p.__extra);
            if (!ex.length && !removedIdx[c]?.size) continue;
            if (ex.length) (extras ||= {})[c] = ex;
            if (typeof routingDetourFactor === 'function') (detour ||= {})[c] = routingDetourFactor(c, catToPOI[c].filter(p => !p.__extra).map(p => p.c));
          }
          netCtxBase = netCats.size ? { cats: netCats, extras, detour, removed: removedIdx } : null;
        } catch { netCtxBase = null; }
      }
      for (let k = 0; k < counted.length; k++) {
        const cB = cent[k];
        const transitCtx = transitReadyFlag ? { ready: true, originStops: transitNearestStops(cB) } : null;
        const netCtx = netCtxBase ? { pt: cB, ...netCtxBase } : null;
        let m = 0;
        for (let ci = 0; ci < SMX_CATS.length; ci++) {
          const cat = SMX_CATS[ci], arr = catToPOI[cat];
          if (!arr || !arr.length) continue;
          const out = {};
          ifCityAccessibilityForBuilding(cB, arr, cat, mode, transitCtx, netCtx, out);
          const t = travelMinutesFromDistOut(out, mode);
          if (Number.isFinite(t) && t <= serviceTargetFor(cat)) m |= 1 << ci;
        }
        masks[k][mi] = m;
        if (++done % 3000 === 0) { if (onProgress) onProgress(done / total); await new Promise(r => setTimeout(r, 0)); }
      }
    }
    // Restore the matrices of the mode the rest of the app is using.
    if (typeof ensureRoutingMatrices === 'function' && typeof fairnessTravelMode !== 'undefined') {
      const fm = normalizeTravelMode(fairnessTravelMode);
      if (fm !== 'transit') { try { await ensureRoutingMatrices(undefined, fm, Array.from(window.activePOICats || [])); } catch {} }
    }
    // Districts = RegSO (named, what planners use); DeSO -> RegSO from the EpiCity demographics.
    const desoToRegso = new Map();
    if (typeof EPI_DEMO !== 'undefined' && EPI_DEMO?.features) for (const f of EPI_DEMO.features) { const q = f.properties || {}; if (q.deso && q.regso) desoToRegso.set(q.deso, q.regso); }
    const byDeso = new Map();
    counted.forEach((fi, k) => {
      const p = feats[fi].properties; p._smx = masks[k];
      const d = desoToRegso.get(p.__synthDeso) || p.__synthDeso; p._smxDist = d;
      let a = byDeso.get(d); if (!a) { a = []; byDeso.set(d, a); } a.push(fi);
    });
    // Income fifths by residents (synthetic per-building income).
    const inc = counted.filter(fi => Number.isFinite(feats[fi].properties.__synthIncome))
      .sort((a, b) => feats[a].properties.__synthIncome - feats[b].properties.__synthIncome);
    const tot = inc.reduce((s, fi) => s + feats[fi].properties.__synthPop, 0);
    let acc = 0, lowInc = null, highInc = null;
    for (const fi of inc) {
      acc += feats[fi].properties.__synthPop;
      if (lowInc == null && acc >= 0.2 * tot) lowInc = feats[fi].properties.__synthIncome;
      if (highInc == null && acc >= 0.8 * tot) highInc = feats[fi].properties.__synthIncome;
    }
    smxData = { sig, fc: baseCityFC, counted, byDeso, lowInc, highInc };
    smxState.pins = smxState.pins.filter(d => byDeso.has(d));
    if (onProgress) onProgress(1);
    return true;
  } finally { smxBusy = false; }
}

// ---------- aggregates ----------
const SMX_GROUPS = [
  { id: 'all', label: 'Everyone', noun: 'residents', w: p => p.__synthPop },
  { id: 'kid', label: 'Children', noun: 'children', w: p => p.__synthPop * (p.__synthChild || 0) },
  { id: 'old', label: 'Older people', noun: 'older people', w: p => p.__synthPop * (p.__synthElder || 0) },
  { id: 'low', label: 'Low income', noun: 'low-income residents', w: p => (Number.isFinite(p.__synthIncome) && smxData?.lowInc != null && p.__synthIncome <= smxData.lowInc) ? p.__synthPop : 0 },
  { id: 'high', label: 'High income', noun: 'high-income residents', w: p => (Number.isFinite(p.__synthIncome) && smxData?.highInc != null && p.__synthIncome >= smxData.highInc) ? p.__synthPop : 0 },
];

// Share of residents (or of a group) reaching ALL applied services by `mode`.
function smxShare(ids, mode, weightFn = p => p.__synthPop, cats = smxApplied()) {
  const feats = baseCityFC.features, A = smxMaskOf(cats), mi = smxModeIdx(mode);
  let W = 0, R = 0;
  for (const fi of ids) {
    const p = feats[fi].properties, w = weightFn(p);
    if (!(w > 0)) continue;
    W += w; if ((A & ~p._smx[mi]) === 0) R += w;
  }
  return W > 0 ? R / W : NaN;
}
function smxGroup() { return smxState.group ? SMX_GROUPS.find(g => g.id === smxState.group) : null; }
// Districts ranked by how many residents of group `g` miss >= 1 applied service
// (absolute people, the planner's unit), with that district's share of the group missing.
function smxAffectedDistricts(g, mode = smxState.mode) {
  if (!smxData || !g) return { rows: [], total: 0 };
  const feats = baseCityFC.features, A = smxMaskOf(smxApplied()), mi = smxModeIdx(mode), rows = [];
  let total = 0;
  for (const [d, ids] of smxData.byDeso) {
    let W = 0, M = 0;
    for (const fi of ids) { const p = feats[fi].properties, w = g.w(p); if (!(w > 0)) continue; W += w; if (A & ~p._smx[mi]) M += w; }
    if (M > 0) rows.push({ d, missing: M, group: W, share: M / W });
    total += M;
  }
  rows.sort((a, b) => b.missing - a.missing);
  return { rows, total };
}
// ---------- area units: the map follows FAVE's Scale (buildings / meso hexagons / districts) ----------
// At meso and district scale each area is coloured by how many people of the chosen
// group (Everyone if none) live there and miss >= 1 applied service (absolute people).
// Why areas: child / elder shares are SCB district values spread synthetically over
// homes (every home > 0), so per-home group maps mark the same homes for every group.
const SMX_DIST_RAMP = [[254, 240, 217], [253, 204, 138], [252, 141, 89], [227, 74, 51], [179, 0, 0]];
function smxScaleLevel() {
  if (typeof districtView !== 'undefined' && districtView) return 'district';
  if (typeof mezoView !== 'undefined' && mezoView) return 'hex';
  return 'building';
}
function smxNiceStep(x) { const e = Math.pow(10, Math.floor(Math.log10(x))), f = x / e; return (f < 2 ? 1 : f < 2.5 ? 2 : f < 5 ? 2.5 : 5) * e; }   // rounded DOWN so 4*step <= 0.8*max: darkest class is never empty
function _smxHexOf(fi) {
  const h3 = window.h3, res = (typeof resolveMezoResolution === 'function') ? resolveMezoResolution() : null;
  if (!h3 || res == null) return null;
  const p = baseCityFC.features[fi].properties;
  if (p._smxHexRes !== res) {
    let c = null; try { c = turf.centroid(baseCityFC.features[fi]).geometry.coordinates; } catch {}
    p._smxHex = c ? h3LatLngToCell(h3, c[1], c[0], res) : null; p._smxHexRes = res;
  }
  return p._smxHex;
}
let _smxAreaCache = { key: '' };
function smxAreaCounts(level = smxScaleLevel()) {
  const g = smxGroup() || SMX_GROUPS[0];
  const key = `${smxTick}|${g.id}|${smxState.mode}|${level}|${typeof mezoResolution !== 'undefined' ? mezoResolution : ''}`;
  if (_smxAreaCache.key === key) return _smxAreaCache;
  const feats = baseCityFC.features, A = smxMaskOf(smxApplied()), mi = smxModeIdx(), m = new Map();
  for (const fi of (smxData?.counted || [])) {
    const p = feats[fi].properties, w = g.w(p); if (!(w > 0)) continue;
    const u = level === 'district' ? p._smxDist : _smxHexOf(fi); if (!u) continue;
    let r = m.get(u); if (!r) { r = { missing: 0, group: 0 }; m.set(u, r); }
    r.group += w; if (A & ~p._smx[mi]) r.missing += w;
  }
  let max = 0; for (const r of m.values()) max = Math.max(max, r.missing);
  const step = max > 0 ? smxNiceStep(max / 5) : 1;
  _smxAreaCache = { key, m, g, level, step, breaks: [1, 2, 3, 4].map(k => k * step) };   // class k: [k*step, (k+1)*step)
  return _smxAreaCache;
}
function smxDistClass(v, breaks) { let k = 0; while (k < breaks.length && v >= breaks[k]) k++; return k; }
function smxDistrictCodeOf(q) { return q.regsokod || q.Regso || q.regso || q.RegSO || q.deso || q.Deso || null; }
function _smxAreaColor(level, key) {
  const { m, breaks } = smxAreaCounts(level), r = key ? m.get(key) : null;
  if (!r || !(r.group > 0)) return [235, 235, 235, 60];           // nobody of this group counted
  if (!(r.missing > 0)) return [...SMX_REACH_ALL_COLOR, 170];      // all reach every service
  return [...SMX_DIST_RAMP[smxDistClass(r.missing, breaks)], 210];
}
// Hooks: views/overlays.js districtOverlayColor / mezoOverlayColor call these first.
function serviceMixAreaActive() { return serviceMixActive() && !!smxData; }
function serviceMixDistrictColor(props) { return _smxAreaColor('district', smxDistrictCodeOf(props || {})); }
function serviceMixHexColor(d) { return _smxAreaColor('hex', d?.hex); }
// District click at district scale pins it (same as clicking a home at building scale).
function smxPinDistrictCode(code) {
  if (!code || !smxData?.byDeso.has(code)) return false;
  const i = smxState.pins.indexOf(code);
  if (i >= 0) smxState.pins.splice(i, 1); else { if (smxState.pins.length >= 4) smxState.pins.shift(); smxState.pins.push(code); }
  if (typeof smxRender === 'function') smxRender(); smxRepaint(); return true;
}
function smxIdsFor(deso) { return deso ? (smxData?.byDeso.get(deso) || []) : (smxData?.counted || []); }
function smxDesoName(d) {
  if (typeof districtFC !== 'undefined' && districtFC?.features) {
    if (!smxDesoName._m || smxDesoName._fc !== districtFC) {
      smxDesoName._fc = districtFC; smxDesoName._m = new Map();
      for (const f of districtFC.features) { const p = f.properties || {}; const code = p.regsokod || p.Regso || p.regso; const nm = p.regsonamn || p.name || p.Namn; if (code && nm) smxDesoName._m.set(code, String(nm).replace(/^RegSO-/, '')); }
    }
    const n = smxDesoName._m.get(d); if (n) return n;
  }
  return d;
}

// Order-free attribution: Shapley value of each applied service in
// v(S) = share of residents who miss at least one service of S (chosen mode).
// Sums exactly to v(all applied). Exact over subsets (k <= 10 → <= 1024).
function smxShapley(ids, mode, cats = smxApplied()) {
  const k = cats.length, out = Object.fromEntries(cats.map(c => [c, 0]));
  if (!k || !ids.length) return { phi: out, total: 0 };
  const feats = baseCityFC.features, mi = smxModeIdx(mode);
  const bitOf = cats.map(c => 1 << SMX_CATS.indexOf(c));
  const hist = new Map(); let W = 0;
  for (const fi of ids) {
    const p = feats[fi].properties; let m = 0;
    for (let j = 0; j < k; j++) if (!(p._smx[mi] & bitOf[j])) m |= 1 << j;   // local bit j = misses cats[j]
    hist.set(m, (hist.get(m) || 0) + p.__synthPop); W += p.__synthPop;
  }
  if (!(W > 0)) return { phi: out, total: 0 };
  const masks = [...hist.entries()];
  const v = new Float64Array(1 << k);
  for (let S = 0; S < (1 << k); S++) { let s = 0; for (const [m, w] of masks) if (m & S) s += w; v[S] = s / W; }
  const fact = [1]; for (let i = 1; i <= k; i++) fact[i] = fact[i - 1] * i;
  for (let j = 0; j < k; j++) {
    let phi = 0;
    for (let S = 0; S < (1 << k); S++) {
      if (S & (1 << j)) continue;
      const s = smxPopcount(S);
      phi += (fact[s] * fact[k - s - 1] / fact[k]) * (v[S | (1 << j)] - v[S]);
    }
    out[cats[j]] = phi;
  }
  return { phi: out, total: v[(1 << k) - 1] };
}

// ---------- map hooks (called from views/layers.js) ----------
let _smxBarrierCache = { tick: -1, m: new Map() };
function _smxDistrictBarrierOrder(d) {
  if (_smxBarrierCache.tick !== smxTick) _smxBarrierCache = { tick: smxTick, m: new Map() };
  let r = _smxBarrierCache.m.get(d);
  if (!r) { const { phi } = smxShapley(smxIdsFor(d), smxState.mode); r = Object.keys(phi).sort((a, b) => phi[b] - phi[a]); _smxBarrierCache.m.set(d, r); }
  return r;
}
function serviceMixColorForFeature(f) {
  const p = f.properties || {};
  if (!smxCounted(p)) return FAIR_UNCOUNTED_COLOR;
  if (smxState.pins.length && !smxState.pins.includes(p._smxDist)) return [190, 190, 190, 70];
  const missed = smxMissedMask(p);
  const g = smxGroup();
  if (smxScaleLevel() !== 'building') return [205, 205, 205, 80];   // hexagons / districts carry the colour
  if (g) {   // "Who reaches all": only homes of this group that miss a service keep colour
    if (!(g.w(p) > 0)) return [200, 200, 200, 60];
    if (!missed) return SMX_REACH_ALL_COLOR;
  }
  if (smxState.colorBy === 'barrier') {
    if (!missed) return SMX_REACH_ALL_COLOR;
    for (const c of _smxDistrictBarrierOrder(p._smxDist)) if (missed & (1 << SMX_CATS.indexOf(c))) return SMX_CAT_COLOR[c];
    return [120, 120, 120];
  }
  const n = smxApplied().length;
  if (!n) return colorFromScore(1);
  return colorFromScore(missedClassLevel(smxPopcount(missed), n));
}
// Elevation: unpinned buildings lie flat while districts are pinned; buildings
// that just lost a service rise briefly (Play / toggling a service).
function serviceMixElevation(f, base) {
  const p = f.properties || {};
  if (!smxCounted(p)) return base;
  if (smxState.pins.length && !smxState.pins.includes(p._smxDist)) return 0;
  const g = smxGroup();
  if (smxScaleLevel() !== 'building') return 0;
  if (g && (!(g.w(p) > 0) || !smxMissedMask(p))) return 0;
  if (p._smxPulse && performance.now() < smxState.pulseUntil) return base + 45;
  return base;
}
// Mark buildings whose number of missed services grew since `prevApplied`.
function smxMarkPulse(prevApplied) {
  if (!smxData) return;
  const feats = baseCityFC.features, Ap = smxMaskOf(prevApplied), An = smxMaskOf(smxApplied()), mi = smxModeIdx();
  for (const fi of smxData.counted) {
    const p = feats[fi].properties;
    p._smxPulse = smxPopcount(An & ~p._smx[mi]) > smxPopcount(Ap & ~p._smx[mi]);
  }
  smxState.pulseUntil = performance.now() + 900;
}
function smxRepaint() { smxTick++; if (typeof updateLayers === 'function') updateLayers(); }

// Legend while the Services view is active (same 5 classes as Urban resident).
function smxUpdateLegend(leg) {
  const n = smxApplied().length;
  const ramp = leg.querySelector('.ramp'), labels = leg.querySelector('.ramp-labels'), note = leg.querySelector('#legendNote');
  if (smxState.colorBy === 'barrier') {
    const cats = smxApplied();
    if (ramp) ramp.style.background = cats.length ? `linear-gradient(to right, ${cats.map((c, i) => `rgb(${SMX_CAT_COLOR[c]}) ${i / cats.length * 100}% ${(i + 1) / cats.length * 100}%`).join(', ')})` : '';
    if (labels) labels.innerHTML = cats.map(c => `<span>${SMX_CAT_LABEL[c]}</span>`).join('');
    if (note) note.textContent = `Building colour = the service that blocks this home most, ranked per district. Pale = reaches all ${n} by ${SMX_MODE_LABEL[smxState.mode].toLowerCase()}.`;
  } else {
    const levels = ACCESS_CLASS_LEVELS.map(l => `rgb(${colorFromScore(l).slice(0, 3).join(',')})`);
    if (ramp) ramp.style.background = `linear-gradient(to right, ${levels.slice().reverse().map((c, i) => `${c} ${i * 20}% ${(i + 1) * 20}%`).join(', ')})`;
    if (labels) labels.innerHTML = '<span>Misses many</span><span>Misses 1</span><span>Reaches all</span>';
    if (note) note.textContent = `Building colour = how many of the ${n} selected services residents cannot reach within target by ${SMX_MODE_LABEL[smxState.mode].toLowerCase()}. Grey = no residents / not urban.`;
  }
  const g = smxGroup();
  const lvl = smxScaleLevel();
  if (lvl !== 'building' && smxData) {
    const { breaks, step, g: gg } = smxAreaCounts(lvl), r = v => Math.round(v).toLocaleString('en'), unit = lvl === 'district' ? 'District' : 'Hexagon';
    if (ramp) ramp.style.background = `linear-gradient(to right, ${SMX_DIST_RAMP.map((c, i) => `rgb(${c}) ${i * 20}% ${(i + 1) * 20}%`).join(', ')})`;
    if (labels) labels.innerHTML = `<span>Fewer than ${r(breaks[0])}</span><span>${r(breaks[3])} or more</span>`;
    if (note) note.innerHTML = `${unit} colour = how many ${gg.noun} live there and miss at least one of the ${n} selected services by ${SMX_MODE_LABEL[smxState.mode].toLowerCase()}. Each step is ${r(step)} more people. Pale green = all reach every service. Light grey = no ${gg.noun} counted.`;
  } else if (g && note) note.textContent = `Showing where ${g.noun} miss at least one of the ${n} selected services by ${SMX_MODE_LABEL[smxState.mode].toLowerCase()} (raised, coloured). Pale and flat = they reach all. Faint grey = no ${g.noun} counted there.`;
  leg.querySelectorAll('.legend-tab').forEach(b => b.setAttribute('data-active', String(b.dataset.colorvar === 'servicemix')));
  const slot = leg.querySelector('#legendScaleSlot'); if (slot) slot.setAttribute('data-disabled', 'true');
}
