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
    const catToPOI = {}, removalCats = new Set();
    for (const { cat, fc } of fetched) {
      const f = (typeof filterFetchedPOIsForWhatIf === 'function') ? filterFetchedPOIsForWhatIf(fc?.features || []) : (fc?.features || []);
      if (f.length < (fc?.features?.length || 0)) removalCats.add(cat);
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
          const netCats = new Set(SMX_CATS.filter(c => routingHasCat(c) && !removalCats.has(c)
            && !(bPOIs[c] || []).some(it => !it.whatIf)));
          let extras = null, detour = null;
          for (const c of netCats) {
            const ex = (catToPOI[c] || []).filter(p => p.__extra);
            if (!ex.length) continue;
            (extras ||= {})[c] = ex;
            if (typeof routingDetourFactor === 'function') (detour ||= {})[c] = routingDetourFactor(c, catToPOI[c].filter(p => !p.__extra).map(p => p.c));
          }
          netCtxBase = netCats.size ? { cats: netCats, extras, detour } : null;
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
  { id: 'all', label: 'Everyone', w: p => p.__synthPop },
  { id: 'kid', label: 'Children', w: p => p.__synthPop * (p.__synthChild || 0) },
  { id: 'old', label: 'Older people', w: p => p.__synthPop * (p.__synthElder || 0) },
  { id: 'low', label: 'Low income', w: p => (Number.isFinite(p.__synthIncome) && smxData?.lowInc != null && p.__synthIncome <= smxData.lowInc) ? p.__synthPop : 0 },
  { id: 'high', label: 'High income', w: p => (Number.isFinite(p.__synthIncome) && smxData?.highInc != null && p.__synthIncome >= smxData.highInc) ? p.__synthPop : 0 },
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
  leg.querySelectorAll('.legend-tab').forEach(b => b.setAttribute('data-active', String(b.dataset.colorvar === 'servicemix')));
  const slot = leg.querySelector('#legendScaleSlot'); if (slot) slot.setAttribute('data-disabled', 'true');
}
