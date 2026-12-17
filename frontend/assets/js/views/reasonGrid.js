// Reason Grid (inspector tab "Robustness", replaces the old Compare tab).
//
// The tab is a short summary: the statement, each planner's verdict over all reasonable
// versions of the model, and FAVE's own verdict. "Open Reason Grid" opens the full view,
// a port of the prototype page (~/Projects/FAVE_multiverse/app/grid.html): belief chips on
// top, the grid on the left (one cell per version, dark = true, each minimal reason one
// block, two planners' frames, ★ = FAVE's current setting) and the side panel on the right.
// Backend: api/robustness (local, no external calls); config in api/robustness/config.json.
(function () {
  const DEC_COLOR = { need: '#d946ef', measure: '#2563eb', mode: '#059669', bundle: '#d97706', unit: '#64748b', weights: '#94a3b8' };
  const PCOL = { A: '#2563eb', B: '#d946ef' };
  const BELIEF_COLOR = '#7c3aed';
  const RG = {
    meta: null, city: null, concl: { type: 'prorich' }, deso: null,
    beliefs: { A: new Set(), B: new Set() }, useB: true,
    data: null, explain: null, agenda: null, baseline: null, scenario: null,
    concede: null, concedePol: true, step: -1, hiReason: null, cell: null,
    mode: 'opt', focus: 'both', showReasons: true, allReasons: false,
    busy: 0, error: null, loading: '', open: false,
    // map link: per-district verdict bitsets of every version, DeSO shapes, the map lens
    dist: null, desoFC: null, lens: null, pin: null, shared: null, sharedBusy: false,
    showPlanners: false, applied: null, mapTick: 0,
    // study: 'grid' = Reason Grid, 'list' = baseline (plain-order grid + filters + text table of reasons).
    // ?rg=grid|list picks it; ?study=1 hides the switch and uses a neutral title.
    cond: 'grid', study: false, filters: {}, show: 'all', log: [],
  };
  try {
    const qs = new URLSearchParams(location.search);
    const c = qs.get('rg') || localStorage.getItem('rg-cond');
    if (c === 'list' || c === 'grid' || c === 'ordered') RG.cond = c;
    RG.study = qs.get('study') === '1';
  } catch (e) { /* no storage */ }
  // 'ordered' = the solver's grid order with the baseline's tools (no reason blocks, no frames):
  // separates the layout from the reason encoding in the study (reviewer confound C1).
  const BASE = () => RG.cond === 'list' || RG.cond === 'ordered';
  // Interaction log for the study (in memory; export with faveReasonGrid.exportLog()).
  function logEv(type, data) { RG.log.push({ t: Date.now(), cond: RG.cond, city: RG.city, concl: RG.concl, type, ...(data || {}) }); }
  let SPECS = [];

  // ---------------- helpers ----------------
  const esc = s => String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const cityKey = () => document.getElementById('citySelect')?.value || 'vaxjo';
  const DEC_LABEL = d => (RG.meta?.decision_labels || {})[d] || d;
  const optLabel = (d, o) => (RG.meta?.option_labels || {})[o] || o;
  const ov = () => document.getElementById('rgOverlay');
  const css = v => getComputedStyle(ov() || document.body).getPropertyValue(v).trim();
  const fmtPct = x => (x == null ? '—' : `${Math.round(100 * x)}%`);
  function chip(text, color, filled) {
    return `<span class="rg-pill" style="border-color:${color};${filled ? `background:${color};color:#fff` : ''}">${text}</span>`;
  }
  const tipEl = () => document.getElementById('rgTip');
  function showTip(e, html) { const t = tipEl(); if (!t) return; t.innerHTML = html; t.hidden = false;
    t.style.left = Math.min(innerWidth - 330, e.clientX + 12) + 'px'; t.style.top = (e.clientY + 12) + 'px'; }
  function hideTip() { const t = tipEl(); if (t) t.hidden = true; }

  async function api(path, body) {
    const r = await fetch(`${API_BASE}/robustness/${path}`, body ? {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) } : {});
    let j = null; try { j = await r.json(); } catch {}
    if (!r.ok) throw new Error((j && (j.detail || j.error)) || `HTTP ${r.status}`);
    return j;
  }
  const ctx = () => ({ city: RG.city, beliefs: [...RG.beliefs.A], pins: {},
                       ...(RG.useB ? { beliefsB: [...RG.beliefs.B] } : {}) });

  function buildSpecs() {        // backend order: itertools.product over decisions in config order
    const D = RG.meta.decisions; SPECS = [{}];
    for (const d of Object.keys(D)) SPECS = SPECS.flatMap(s => D[d].map(o => ({ ...s, [d]: o })));
  }
  const specIndex = sp => SPECS.findIndex(s => Object.keys(s).every(d => s[d] === sp[d]));

  // FAVE's current setting as one version. Exact for mode / unit / weights / need; the
  // service bundle and the measure are the NEAREST version (listed in `notes`).
  function faveSetting() {
    const D = RG.meta.decisions;
    const mode = document.getElementById('fairnessTravelMode')?.value || 'walking';
    const resident = (typeof fairCleanEquity !== 'undefined') ? !!fairCleanEquity : true;
    const cats = window.activePOICats ? [...window.activePOICats] : [];
    let bundle = 'all', best = -1, exact = false;
    for (const [k, list] of Object.entries(RG.meta.bundles || {})) {
      const inter = cats.filter(c => list.includes(c)).length;
      const jac = inter / (new Set([...cats, ...list]).size || 1);
      if (jac > best) { best = jac; bundle = k; exact = jac === 1; }
    }
    const notes = [];
    if (!exact) notes.push(`services: nearest bundle "${optLabel('bundle', bundle)}"`);
    let sp;
    if (resident) {
      sp = { mode, bundle, measure: cats.length === 1 ? 'time_mean' : 'cum_t1', weights: 'equal', need: '0.0', unit: 'resident' };
      if (cats.length !== 1) notes.push('"services beyond target" shown as the within-target share');
    } else {
      const s = (typeof EPI_SOCIO_STRENGTH !== 'undefined') ? EPI_SOCIO_STRENGTH : 0.5;
      sp = { mode, bundle, measure: 'gravity_k1', weights: 'priority', need: s >= 0.75 ? '1.0' : s > 0 ? '0.5' : '0.0', unit: 'log_pop' };
      notes.push('the grid counts urban DeSOs only (as the Urban resident unit)');
    }
    for (const d of Object.keys(sp)) if (!D[d] || !D[d].includes(sp[d])) delete sp[d];
    return { spec: sp, notes };
  }

  // What-if edits currently on the map, in the backend's format.
  function collectWhatIf() {
    const cats = RG.meta.categories || [];
    const added = {};
    const push = (cat, c) => { if (Array.isArray(c) && Number.isFinite(c[0])) (added[cat] ||= []).push([+c[0], +c[1]]); };
    try {
      const wi = (typeof collectWhatIfPOIsByCat === 'function') ? collectWhatIfPOIsByCat(cats) : {};
      Object.entries(wi || {}).forEach(([cat, items]) => items.forEach(it => push(cat, it.c)));
      const bp = (typeof collectBuildingPOIsByCat === 'function') ? collectBuildingPOIsByCat(cats, { includeWhatIf: true }) : {};
      Object.entries(bp || {}).forEach(([cat, items]) => items.filter(it => it.whatIf).forEach(it => push(cat, it.c)));
    } catch (e) { console.warn('[reasonGrid] what-if collect failed', e); }
    for (const cat of Object.keys(added)) {
      const seen = new Set();
      added[cat] = added[cat].filter(c => { const k = c.map(v => v.toFixed(6)).join(); if (seen.has(k)) return false; seen.add(k); return true; });
    }
    const changed = (typeof getWhatIfChangedCentroids === 'function') ? getWhatIfChangedCentroids() : [];
    return { added, changed };
  }

  function conclText(c, pol) {
    const neg = pol === false, v = RG.meta?.verdicts || {};
    if (c.type === 'prorich') return neg ? 'access does NOT favour richer residents' : 'access favours richer residents';
    const many = Array.isArray(c.deso) ? `all ${c.deso.length} selected districts` : null;
    if (many && c.type === 'worst') return `${many} are ${neg ? 'NOT ' : ''}among the worst-served ${Math.round(100 * (v.worst?.share || 0.2))}%`;
    if (many && c.type === 'beyond') return `${many}' residents are ${neg ? 'NOT ' : ''}beyond the target time on average`;
    if (c.type === 'worst') return `${c.deso || 'a district'} is ${neg ? 'NOT ' : ''}among the worst-served ${Math.round(100 * (v.worst?.share || 0.2))}%`;
    if (c.type === 'beyond') return `${c.deso || 'a district'}'s residents are ${neg ? 'NOT ' : ''}beyond the target time on average`;
    if (c.type === 'whatif') return `the what-if scenario ${neg ? 'does NOT lower' : 'lowers'} inequality (${(v.whatif?.index || 'ge2').toUpperCase()} by ≥ ${Math.round(100 * (v.whatif?.min_rel_change || 0))}%)`;
    return '';
  }

  // ---------------- data flow ----------------
  async function ensureMeta() {
    if (RG.meta) return;
    RG.meta = await api('meta');
    buildSpecs();
    for (const p of ['A', 'B']) (RG.meta.frames[p]?.beliefs || []).forEach(b => { if (RG.meta.beliefs[b]) RG.beliefs[p].add(b); });
  }

  async function refresh() {
    const tick = ++RG.busy;
    try {
      await ensureMeta();
      if (RG.city !== cityKey()) {
        RG.city = cityKey(); RG.deso = null; RG.scenario = null; RG.baseline = null;
        RG.concl = { type: 'prorich' };
      }
      RG.error = null;
      const bkey = [...RG.beliefs.A].sort().join();
      if (!RG.baseline || RG.baseline._beliefs !== bkey) {
        RG.loading = `Running all ${RG.meta.n_specs.toLocaleString()} versions for this city (first time up to ~10 s)…`; renderAll();
        RG.baseline = await api('baseline', ctx()); RG.baseline._beliefs = bkey;
        if (tick !== RG.busy) return;
      }
      if (!RG.dist || RG.dist.city !== RG.city) await loadDistricts();
      requestSharedLayout();
      const needsDeso = (RG.concl.type === 'worst' || RG.concl.type === 'beyond') && !RG.concl.deso;
      const needsScen = RG.concl.type === 'whatif' && !RG.concl.scenario;
      if (needsDeso || needsScen) { RG.data = null; RG.loading = ''; renderAll(); return; }
      RG.loading = 'Finding the smallest reasons and the grid order (ASP)…'; renderAll();
      const body = { ...ctx(), concl: RG.concl, ref: faveSetting().spec };
      const [g, ex, ag] = await Promise.all([api('grid', body), api('explain', body),
        RG.useB ? api('agenda', body).catch(() => null) : Promise.resolve(null)]);
      if (tick !== RG.busy) return;
      Object.assign(RG, { data: g, explain: ex, agenda: ag, concede: null, cell: null, hiReason: null, step: -1, loading: '', keepBox: null, keepP: null, filters: {} });
      if (RG.pin === -1) { RG.pin = null; RG.lens = null; }
      RG.mapTick++; if (RG.open && typeof updateLayers === 'function') updateLayers(); scheduleGlyphs();
    } catch (e) {
      if (tick !== RG.busy) return;
      RG.error = String(e.message || e); RG.loading = '';
    }
    renderAll();
  }

  // ---------------- map link ----------------
  // Per district, the verdict of every version as a bitset (bit i = version i). With these the
  // map can show any SET of versions (one cell, a reason, a frame) instantly in the browser.
  function hexToBytes(h) { const a = new Uint8Array(h.length / 2); for (let i = 0; i < a.length; i++) a[i] = parseInt(h.substr(2 * i, 2), 16); return a; }
  const bit = (bytes, i) => (bytes[i >> 3] >> (7 - (i & 7))) & 1;
  async function loadDistricts() {
    const city = RG.city;
    const [d, fc] = await Promise.all([api('districts', { city }),
      fetch(`assets/data/cities/${city}/demographics/deso.geojson`).then(r => r.json()).catch(() => null)]);
    const idx = new Map(d.deso.map((k, j) => [k, j]));
    RG.dist = { city, deso: d.deso, idx, pop: d.pop, worst: d.worst.map(hexToBytes), beyond: d.beyond.map(hexToBytes) };
    RG.desoFC = fc ? { type: 'FeatureCollection', features: fc.features.filter(f => idx.has(String(f.properties.deso))) } : null;
  }
  // districts in the current statement (one, or a map selection)
  function selectedSet() {
    const d = (RG.concl.type === 'worst' || RG.concl.type === 'beyond') ? RG.concl.deso : null;
    return new Set(d == null ? [] : [].concat(d));
  }
  const distKind = () => (RG.concl.type === 'beyond' ? 'beyond' : 'worst');
  const versionsIn = box => { const o = []; SPECS.forEach((sp, i) => { if (Object.entries(box).every(([d, opts]) => opts.includes(sp[d]))) o.push(i); }); return o; };
  function specText(sp) { return Object.keys(RG.meta.decisions).map(d => optLabel(d, sp[d])).join(' · '); }
  // lens = {kind:'set', versions, label} or null (= planners' certainty)
  function setLens(lens) { RG.lens = lens; RG.mapTick++; if (typeof updateLayers === 'function') updateLayers(); renderMapLegend(); scheduleGlyphs(); }

  /** deck.gl layer for views/layers.js updateLayers(): DeSO outlines only (no fill); verdicts are in the glyphs. */
  function mapLayer() {
    if (!RG.open || !RG.desoFC || !RG.dist) return null;
    const selSet = selectedSet();
    return new deck.GeoJsonLayer({
      id: 'reason-grid-deso', data: RG.desoFC, pickable: true, stroked: true, filled: true,
      getFillColor: [0, 0, 0, 0],      // no colour: FAVE's fairness colours stay; the verdicts are in the glyphs
      getLineColor: f => selSet.has(String(f.properties.deso)) ? [17, 24, 39, 255] : [27, 36, 48, 110],
      getLineWidth: f => selSet.has(String(f.properties.deso)) ? 3 : 1, lineWidthUnits: 'pixels',
      updateTriggers: { getLineColor: [[...selSet].join(), RG.mapTick], getLineWidth: [[...selSet].join(), RG.mapTick] },
      onHover: info => {
        if (!info.object) { hideTip(); return; }
        const code = String(info.object.properties.deso), j = RG.dist.idx.get(code); if (j == null) { hideTip(); return; }
        const B = RG.dist[distKind()][j]; let t = 0; for (let i = 0; i < SPECS.length; i++) t += bit(B, i);
        const a = { code, name: regsoName(info.object.properties.regso) };
        const e = info.srcEvent || {}; showTip({ clientX: e.clientX || info.x, clientY: e.clientY || info.y },
          `<b>${dName(a)}</b><br>${distKind() === 'beyond' ? 'beyond target' : 'worst-served'} in <b>${t} of ${SPECS.length}</b> versions${t ? '' : ' (never)'}<br><i>click: ask about this district in the grid</i>`);
      },
      onClick: info => {
        if (!info.object) return false;
        const code = String(info.object.properties.deso);
        RG.deso = code; RG.concl = { type: RG.concl.type === 'beyond' ? 'beyond' : 'worst', deso: code }; logEv('map_click', { deso: code });
        RG.pin = null; RG.lens = null; RG.data = null; refresh(); return true;
      },
    });
  }
  function renderMapLegend() {
    const el = ov() && ov().querySelector('#rgMapLegend'); if (!el || !RG.data) return;
    const k = distKind() === 'beyond' ? 'beyond target' : 'worst-served';
    const L = RG.lens, nSel = selectedSet().size;
    const cityWide = !(RG.concl.type === 'worst' || RG.concl.type === 'beyond');
    let h = `<b>Map →</b> each district shows a small copy of this grid: <span class="rgk-sw" style="background:${css('--worst')}"></span> = ${k} in that version${cityWide ? ` <span class="rg-q">(the statement above is city-wide; the map shows each district's own "${k}" verdict)</span>` : ''}. Key on the map.`;
    if (L && L.kind === 'set') h += ` <span class="rg-q">Now: <b>${esc(L.label)}</b>${L.versions.length > 4 ? ` (${L.versions.length} versions; others faded)` : ''}${L.sticky ? ' · <a href="#" data-unpin>clear</a>' : ''}</span>`;
    h += `<div style="margin-top:4px"><button class="rg-btn ${GL.lassoOn ? 'on' : ''}" data-lasso>${GL.lassoOn ? 'Draw around districts… (Esc cancels)' : 'Select districts on the map'}</button>
      <span class="rg-q">${nSel > 1 ? `<b>${nSel} districts</b>: grid = versions where <b>all</b> of them are ${k}.${RG.data.holds && !RG.data.holds.some(Boolean) ? ' <b>No version flags all of them</b>; shift+click to remove some.' : ''}` : 'lasso or shift+click boxes to ask about a group'}</span></div>`;
    el.innerHTML = h;
    const lb = el.querySelector('[data-lasso]'); if (lb) lb.onclick = () => setLasso(!GL.lassoOn);
    const u = el.querySelector('[data-unpin]'); if (u) u.onclick = e => { e.preventDefault(); RG.pin = null; setLens(null); rgRender(); };
  }



  // ---------------- map glyphs: a small copy of the grid in every district ----------------
  // Same layout as the big grid, so the same position = the same version everywhere. Dark = the
  // district gets the district verdict (worst-served / beyond target) in that version. Drawn on a
  // 2D canvas above the map (no fill colour, so FAVE's fairness colours stay readable).
  // Zoom: 'full' (one pixel block per version) or 'coarse' (outer decisions only, shade = share).
  const GL = { canvas: null, anchors: null, place: null, imgs: null, imgKey: '', raf: 0, hit: [], hover: null, bound: false };
  const mapOK = () => typeof map !== 'undefined' && map && map.getContainer && map.project;
  function regsoName(code) {
    try {
      if (!GL.regso && typeof districtFC !== 'undefined' && districtFC?.features)
        GL.regso = new Map(districtFC.features.map(f => [f.properties.regsokod, f.properties.regsonamn]));
      return (GL.regso && GL.regso.get(code)) || '';
    } catch { return ''; }
  }
  const anyBit = bytes => bytes.some(b => b !== 0);
  const dName = a => a.name ? `${esc(a.name)} <span class="rg-q">(${esc(a.code)})</span>` : esc(a.code);
  function glyphAnchors() {
    if (GL.anchors && GL.anchors.city === RG.city && GL.anchors.n === (RG.desoFC?.features.length || 0)) return GL.anchors.list;
    const list = [];
    for (const f of (RG.desoFC?.features || [])) {
      const code = String(f.properties.deso), j = RG.dist.idx.get(code); if (j == null) continue;
      let p = null; try { p = turf.pointOnFeature(f).geometry.coordinates; } catch { try { p = turf.centroid(f).geometry.coordinates; } catch {} }
      if (p) list.push({ code, j, ll: p, pop: RG.dist.pop?.[j] || 0, name: regsoName(f.properties.regso) });
    }
    list.sort((a, b) => b.pop - a.pop);
    GL.regso = null; GL.anchors = { city: RG.city, n: RG.desoFC?.features.length || 0, list };
    return list;
  }
  function glyphCanvas() {
    if (!mapOK()) return null;
    const box = map.getContainer();
    if (!GL.canvas || GL.canvas.parentNode !== box) {
      GL.canvas = document.createElement('canvas'); GL.canvas.id = 'rgGlyphCanvas';
      Object.assign(GL.canvas.style, { position: 'absolute', left: 0, top: 0, pointerEvents: 'none', zIndex: 4 });
      box.appendChild(GL.canvas);
    }
    if (!GL.bound) { GL.bound = true; bindGlyphEvents(box); map.on('render', scheduleGlyphs); }
    return GL.canvas;
  }
  // coarse axis = leading decisions while the product stays <= maxN
  function coarseDecs(L, ds, maxN = 12) { const o = []; let p = 1; for (const d of ds) { if (p * L.levels[d].length > maxN) break; o.push(d); p *= L.levels[d].length; } return o.length ? o : [ds[0]]; }
  function glyphGeom(L) {
    const nx = prodLen(L, L.X), ny = prodLen(L, L.Y);
    const cX = coarseDecs(L, L.X), cY = coarseDecs(L, L.Y);
    return { nx, ny, cX, cY, cx: prodLen(L, cX), cy: prodLen(L, cY), divX: nx / prodLen(L, cX), divY: ny / prodLen(L, cY) };
  }
  // which version sits at each grid position (for hit testing on the map)
  let _posKey = null, _posArr = null;
  function posToSpec(L) {
    if (_posKey === L) return _posArr;
    const { nx, ny } = glyphGeom(L); _posArr = new Int32Array(nx * ny).fill(-1);
    SPECS.forEach((s, i) => { const [x, y] = rgPos(L, s); _posArr[y * nx + x] = i; });
    _posKey = L; return _posArr;
  }
  const hexRGB = h => { const v = parseInt(h.replace('#', ''), 16); return [(v >> 16) & 255, (v >> 8) & 255, v & 255]; };
  function scheduleGlyphs() { if (GL.raf) return; GL.raf = requestAnimationFrame(() => { GL.raf = 0; drawGlyphs(); }); }
  function clearGlyphs() { if (GL.canvas) { const c = GL.canvas.getContext('2d'); c.setTransform(1, 0, 0, 1, 0, 0); c.clearRect(0, 0, GL.canvas.width, GL.canvas.height); } GL.hit = []; }

  // level + which districts get a glyph (greedy, no overlaps, largest population first)
  function placeGlyphs(L, pts, W, H) {
    const G = glyphGeom(L), key = `${map.getZoom().toFixed(2)}|${map.getPitch().toFixed(0)}|${map.getBearing().toFixed(0)}|${G.nx}x${G.ny}|${W}x${H}|${pts.length}|${distKind()}`;
    const levels = [['full', 1], ['coarse', 3], ['coarse', 2]];
    if (GL.place && GL.place.key === key) return GL.place;
    let best = null;
    for (const [lv, p] of levels) {
      const w = (lv === 'full' ? G.nx : G.cx) * p + 4, h = (lv === 'full' ? G.ny : G.cy) * p + 4;
      const kept = [], boxes = [];
      for (const a of pts) {
        if (!a.flagged) continue;
        const x0 = a.x - w / 2, y0 = a.y - h / 2;
        if (boxes.some(b => x0 < b[2] + 2 && x0 + w + 2 > b[0] && y0 < b[3] + 2 && y0 + h + 2 > b[1])) continue;
        boxes.push([x0, y0, x0 + w, y0 + h]); kept.push(a.code);
      }
      const nF = pts.filter(a => a.flagged).length;
      const cand = { key, lv, p, w, h, kept: new Set(kept), share: kept.length / Math.max(1, nF) };
      if (cand.share >= 0.6) { best = cand; break; }
      if (!best || cand.share > best.share + 0.15) best = cand;
    }
    GL.place = best; return best;
  }
  // one bitmap per district for the current layout, statement kind, lens and level
  function glyphImages(L, P) {
    const lens = RG.lens && RG.lens.kind === 'set' && RG.lens.versions.length > 4 ? RG.lens : null;
    const key = `${RG.city}|${distKind()}|${P.lv}|${P.p}|${lens ? lens.label + lens.versions.length : ''}|${JSON.stringify([L.X, L.Y, L.levels])}`;
    if (GL.imgKey === key && GL.imgs) return GL.imgs;
    const G = glyphGeom(L), B = RG.dist[distKind()], TC = hexRGB(css('--worst') || '#c2410c');
    let inL = null; if (lens) { inL = new Uint8Array(SPECS.length); for (const i of lens.versions) inL[i] = 1; }
    const pos = SPECS.map(s => rgPos(L, s));
    const imgs = new Map();
    for (const a of glyphAnchors()) {
      const bytes = B[a.j];
      const cw = P.lv === 'full' ? G.nx : G.cx, ch = P.lv === 'full' ? G.ny : G.cy;
      const cv = document.createElement('canvas'); cv.width = cw * P.p; cv.height = ch * P.p;
      const ctx = cv.getContext('2d'), im = ctx.createImageData(cw, ch), d = im.data;
      if (P.lv === 'full') {
        for (let i = 0; i < SPECS.length; i++) {
          const [x, y] = pos[i], o = 4 * (y * cw + x), t = bit(bytes, i), on = !inL || inL[i];
          if (t) { d[o] = TC[0]; d[o + 1] = TC[1]; d[o + 2] = TC[2]; d[o + 3] = on ? 255 : 55; }
          else { d[o] = 226; d[o + 1] = 230; d[o + 2] = 236; d[o + 3] = on ? 255 : 90; }
        }
      } else {
        const tot = new Float32Array(cw * ch), cnt = new Float32Array(cw * ch);
        for (let i = 0; i < SPECS.length; i++) {
          if (inL && !inL[i]) continue;
          const [x, y] = pos[i], k = Math.floor(y / G.divY) * cw + Math.floor(x / G.divX);
          cnt[k]++; tot[k] += bit(bytes, i);
        }
        for (let k = 0; k < cw * ch; k++) {
          const o = 4 * k, s = cnt[k] ? tot[k] / cnt[k] : 0;
          if (!cnt[k]) { d[o] = d[o + 1] = d[o + 2] = 240; d[o + 3] = 120; continue; }
          d[o] = Math.round(226 + (TC[0] - 226) * s); d[o + 1] = Math.round(230 + (TC[1] - 230) * s); d[o + 2] = Math.round(236 + (TC[2] - 236) * s); d[o + 3] = 255;
        }
      }
      const tmp = document.createElement('canvas'); tmp.width = cw; tmp.height = ch; tmp.getContext('2d').putImageData(im, 0, 0);
      ctx.imageSmoothingEnabled = false; ctx.drawImage(tmp, 0, 0, cw * P.p, ch * P.p);
      imgs.set(a.code, cv);
    }
    GL.imgs = imgs; GL.imgKey = key; return imgs;
  }
  function drawGlyphs() {
    renderMapKey();
    if (!RG.open || !RG.dist || !RG.data || !mapOK()) { clearGlyphs(); return; }
    const cv = glyphCanvas(); if (!cv) return;
    const box = map.getContainer(), W = box.clientWidth, H = box.clientHeight, dpr = window.devicePixelRatio || 1;
    if (cv.width !== Math.round(W * dpr) || cv.height !== Math.round(H * dpr)) { cv.width = Math.round(W * dpr); cv.height = Math.round(H * dpr); cv.style.width = W + 'px'; cv.style.height = H + 'px'; }
    const c = cv.getContext('2d'); c.setTransform(dpr, 0, 0, dpr, 0, 0); c.clearRect(0, 0, W, H); c.imageSmoothingEnabled = false;
    const L = rgLayout(); if (!L) return;
    const left = ov()?.getBoundingClientRect().right - box.getBoundingClientRect().left || 0;
    const pts = [];
    const BK = RG.dist[distKind()];
    for (const a of glyphAnchors()) { const q = map.project(a.ll); if (q.x > left - 40 && q.x < W + 40 && q.y > -40 && q.y < H + 40) pts.push({ ...a, x: q.x, y: q.y, flagged: anyBit(BK[a.j]) }); }
    const selSet = selectedSet();
    pts.sort((a, b) => (selSet.has(b.code) ? 1 : 0) - (selSet.has(a.code) ? 1 : 0));   // selected districts get a glyph first
    GL.pts = pts;
    const P = placeGlyphs(L, pts, W, H), imgs = glyphImages(L, P), G = glyphGeom(L);
    const lensFew = RG.lens && RG.lens.kind === 'set' && RG.lens.versions.length <= 4 ? RG.lens.versions : null;
    const frames = [];   // planner frames stay in the big grid only (keeps the glyph to one colour)
    // frames only when they are a few clean rectangles (in some layouts a frame is many thin strips)
    const fr = frames.map(([b, col, dash]) => [rgRects(L, b), col, dash]).filter(([r]) => r.length <= 4);
    GL.hit = [];
    for (const a of pts) {
      if (!P.kept.has(a.code)) {
        c.beginPath(); c.arc(a.x, a.y, a.flagged ? 2 : 2.5, 0, 6.3);
        if (a.flagged) { c.fillStyle = css('--worst') || '#c2410c'; c.fill(); }
        else { c.fillStyle = 'rgba(255,255,255,.9)'; c.fill(); c.strokeStyle = 'rgba(27,36,48,.6)'; c.lineWidth = 1; c.stroke(); }
        if (selSet.has(a.code)) { c.strokeStyle = '#111827'; c.lineWidth = 2; c.beginPath(); c.arc(a.x, a.y, 6, 0, 6.3); c.stroke(); }
        continue;
      }
      const x0 = Math.round(a.x - P.w / 2), y0 = Math.round(a.y - P.h / 2), isSel = selSet.has(a.code), isHov = GL.hover && GL.hover.code === a.code;
      c.fillStyle = 'rgba(255,255,255,.9)'; c.fillRect(x0, y0, P.w, P.h);
      c.lineWidth = isSel ? 2.5 : isHov ? 1.5 : 1; c.strokeStyle = isSel || isHov ? '#111827' : 'rgba(27,36,48,.45)'; c.strokeRect(x0 + .5, y0 + .5, P.w - 1, P.h - 1);
      const img = imgs.get(a.code); if (img) c.drawImage(img, x0 + 2, y0 + 2);
      for (const [rects, col, dash] of fr) {
        c.strokeStyle = col; c.lineWidth = 1; c.setLineDash(dash);
        for (const [rx, ry] of rects) c.strokeRect(x0 + 2 + rx[0] * P.p - .5, y0 + 2 + ry[0] * P.p - .5, (rx[1] - rx[0]) * P.p + 1, (ry[1] - ry[0]) * P.p + 1);
        c.setLineDash([]);
      }
      if (lensFew) for (const i of lensFew) {
        let [x, y] = rgPos(L, SPECS[i]); let pw = P.p;
        if (P.lv === 'coarse') { x = Math.floor(x / G.divX); y = Math.floor(y / G.divY); }
        c.strokeStyle = '#111827'; c.lineWidth = 1.5; c.strokeRect(x0 + 2 + x * pw - 2, y0 + 2 + y * pw - 2, pw + 4, pw + 4);
      }
      GL.hit.push({ code: a.code, name: a.name, j: a.j, x0: x0 + 2, y0: y0 + 2, x1: x0 + P.w - 2, y1: y0 + P.h - 2, p: P.p, lv: P.lv });
    }
    if (GL.hover && !GL.hit.some(h => h.code === GL.hover.code)) GL.hover = null;
    if (GL.lassoPath && GL.lassoPath.length > 1) {
      c.beginPath(); GL.lassoPath.forEach(([x, y], k) => k ? c.lineTo(x, y) : c.moveTo(x, y)); c.closePath();
      c.fillStyle = 'rgba(17,24,39,.06)'; c.fill(); c.setLineDash([5, 4]); c.strokeStyle = '#111827'; c.lineWidth = 1.5; c.stroke(); c.setLineDash([]);
    }
  }
  // ---- map selection → statement ("all these districts are worst-served") → exact reasons
  function selectDistricts(codes) {
    codes = [...new Set(codes)];
    if (!codes.length) return;
    const type = RG.concl.type === 'beyond' ? 'beyond' : 'worst';
    RG.concl = { type, deso: codes.length === 1 ? codes[0] : codes };
    if (codes.length === 1) RG.deso = codes[0];
    logEv('map_select', { n: codes.length, deso: codes });
    RG.pin = null; RG.lens = null; RG.data = null; refresh();
  }
  function setLasso(on) {
    GL.lassoOn = on; GL.lassoPath = null;
    if (mapOK()) map.getCanvas().style.cursor = on ? 'crosshair' : '';
    renderMapLegend(); scheduleGlyphs();
  }
  const inPoly = (x, y, P) => { let c = false; for (let i = 0, j = P.length - 1; i < P.length; j = i++) {
    const [xi, yi] = P[i], [xj, yj] = P[j]; if ((yi > y) !== (yj > y) && x < (xj - xi) * (y - yi) / (yj - yi) + xi) c = !c; } return c; };
  // key in the map corner: what a box is, what the marks mean
  function renderMapKey() {
    if (!mapOK()) return;
    const box = map.getContainer();
    let k = box.querySelector('#rgMapKey');
    if (!RG.open || !RG.dist || !RG.data) { if (k) k.hidden = true; return; }
    if (!k) { k = document.createElement('div'); k.id = 'rgMapKey'; box.appendChild(k); }
    const left = Math.max(0, (ov()?.getBoundingClientRect().right || 0) - box.getBoundingClientRect().left) + 12;
    k.style.left = left + 'px'; k.hidden = false;
    const lv = GL.place?.lv || 'full', verdict = distKind() === 'beyond' ? 'beyond target' : 'worst-served';
    const T = css('--worst') || '#c2410c', F = '#e2e6ec';
    const key = `${lv}|${verdict}|${T}`;
    if (k.dataset.key === key) return;
    k.dataset.key = key;
    // sample box: a few squares, one outlined
    const cells = [[0, 0, 1], [1, 0, 1], [2, 0, 0], [3, 0, 0], [0, 1, 1], [1, 1, 0], [2, 1, 0], [3, 1, 0], [0, 2, 0], [1, 2, 0], [2, 2, 1], [3, 2, 0]];
    const sq = (x, y, on, z = 7) => `<rect x="${3 + x * z}" y="${3 + y * z}" width="${z - 1}" height="${z - 1}" fill="${on ? T : F}"/>`;
    const sample = `<svg width="36" height="27" aria-hidden="true"><rect x=".5" y=".5" width="35" height="26" fill="#fff" stroke="#1b2430" stroke-opacity=".45"/>${cells.map(c => sq(...c)).join('')}<rect x="15.5" y="9.5" width="8" height="8" fill="none" stroke="#111827" stroke-width="1.5"/></svg>`;
    const ramp = `<svg width="54" height="10" aria-hidden="true"><defs><linearGradient id="rgKeyRamp"><stop offset="0" stop-color="${F}"/><stop offset="1" stop-color="${T}"/></linearGradient></defs><rect width="54" height="10" fill="url(#rgKeyRamp)" stroke="#1b2430" stroke-opacity=".3"/></svg>`;
    k.innerHTML = `<div class="rgk-t">Map: ${verdict}, per model version</div>
      <div class="rgk-row">${sample}<div><b>1 box = 1 district</b>: a mini copy of the grid, placed on its district.</div></div>
      ${lv === 'full'
        ? `<div class="rgk-row"><span class="rgk-sw" style="background:${T}"></span><div>${verdict} in that version</div></div>
           <div class="rgk-row"><span class="rgk-sw" style="background:${F}"></span><div>not ${verdict}</div></div>`
        : `<div class="rgk-row">${ramp}<div>share of versions ${verdict}<br>(zoom in: one square per version)</div></div>`}
      <div class="rgk-row"><span class="rgk-sw rgk-out"></span><div>version you point at</div></div>
      <div class="rgk-row"><span class="rgk-dot rgk-hollow"></span><div>never ${verdict}</div></div>
      <div class="rgk-row"><span class="rgk-dot" style="background:${T}"></span><div>no room for a box (zoom in)</div></div>`;
  }

  // map → grid: the version under the pointer inside a glyph
  function glyphAt(e) {
    if (!RG.open || !GL.hit.length || !mapOK()) return null;
    const r = map.getContainer().getBoundingClientRect(), x = e.clientX - r.left, y = e.clientY - r.top;
    for (let k = GL.hit.length - 1; k >= 0; k--) {
      const h = GL.hit[k]; if (x < h.x0 - 2 || x > h.x1 + 2 || y < h.y0 - 2 || y > h.y1 + 2) continue;
      const L = rgLayout(), G = glyphGeom(L);
      let gx = Math.floor((x - h.x0) / h.p), gy = Math.floor((y - h.y0) / h.p);
      let versions;
      if (h.lv === 'full') { gx = Math.max(0, Math.min(G.nx - 1, gx)); gy = Math.max(0, Math.min(G.ny - 1, gy)); const i = posToSpec(L)[gy * G.nx + gx]; versions = i >= 0 ? [i] : []; }
      else { gx = Math.max(0, Math.min(G.cx - 1, gx)); gy = Math.max(0, Math.min(G.cy - 1, gy));
        versions = []; SPECS.forEach((s, i) => { const [px, py] = rgPos(L, s); if (Math.floor(px / G.divX) === gx && Math.floor(py / G.divY) === gy) versions.push(i); }); }
      return { ...h, versions, gx, gy };
    }
    return null;
  }
  function bindGlyphEvents(box) {
    const local = e => { const r = box.getBoundingClientRect(); return [e.clientX - r.left, e.clientY - r.top]; };
    box.addEventListener('pointerdown', e => {
      if (!RG.open || !GL.lassoOn || e.button !== 0) return;
      e.stopPropagation(); e.preventDefault(); GL.lassoPath = [local(e)]; hideTip();
    }, true);
    window.addEventListener('pointermove', e => {
      if (!GL.lassoPath) return;
      const p = local(e), q = GL.lassoPath[GL.lassoPath.length - 1];
      if (Math.hypot(p[0] - q[0], p[1] - q[1]) > 3) { GL.lassoPath.push(p); scheduleGlyphs(); }
    }, true);
    window.addEventListener('pointerup', e => {
      if (!GL.lassoPath) return;
      const P = GL.lassoPath; GL.lassoPath = null; e.stopPropagation();
      const codes = P.length > 2 ? (GL.pts || []).filter(a => inPoly(a.x, a.y, P)).map(a => a.code) : [];
      setLasso(false);
      if (codes.length) selectDistricts(codes); else scheduleGlyphs();
    }, true);
    const block = e => { if (GL.lassoOn || GL.lassoPath) { e.stopPropagation(); return; } if (glyphAt(e)) { e.stopPropagation(); if (e.type !== 'pointermove' && e.type !== 'mousemove') e.preventDefault?.(); } };
    ['pointerdown', 'mousedown', 'pointerup', 'mouseup', 'dblclick', 'touchstart'].forEach(t => box.addEventListener(t, block, true));
    box.addEventListener('mousemove', e => {
      if (!RG.open) return;
      if (GL.lassoOn || GL.lassoPath) { e.stopPropagation(); return; }
      const h = glyphAt(e), prev = GL.hover;
      GL.hover = h;
      if (!h) { if (prev) { map.getCanvas().style.cursor = ''; hideTip(); markGridCells(null); if (!RG.pin) setLens(null); scheduleGlyphs(); } return; }
      e.stopPropagation(); map.getCanvas().style.cursor = 'pointer';
      const B = RG.dist[distKind()][h.j], k = distKind() === 'beyond' ? 'beyond target' : 'worst-served';
      if (h.versions.length === 1) {
        const s = SPECS[h.versions[0]];
        showTip(e, `<b>${dName(h)}</b> — ${bit(B, h.versions[0]) ? `<b>${k}</b>` : `not ${k}`} in this version:<br>${Object.keys(RG.meta.decisions).map(d => `${DEC_LABEL(d)}: <b>${esc(optLabel(d, s[d]))}</b>`).join('<br>')}<br><i>click: check this district and run this version in FAVE</i>`);
      } else {
        const t = h.versions.reduce((a, i) => a + bit(B, i), 0);
        showTip(e, `<b>${dName(h)}</b> — ${k} in <b>${t} of ${h.versions.length}</b> versions of this block<br><i>zoom in to see single versions; click: check this district</i>`);
      }
      markGridCells(h.versions);
      if (!RG.pin && h.versions.length === 1 && (!RG.lens || RG.lens.versions[0] !== h.versions[0])) setLens({ kind: 'set', versions: h.versions, label: `version ${specText(SPECS[h.versions[0]])}` });
      if (!prev || prev.code !== h.code || prev.gx !== h.gx || prev.gy !== h.gy) scheduleGlyphs();
    }, true);
    box.addEventListener('mouseleave', () => { if (GL.hover) { GL.hover = null; hideTip(); markGridCells(null); scheduleGlyphs(); } });
    box.addEventListener('click', async e => {
      if (GL.lassoOn) { e.stopPropagation(); e.preventDefault(); return; }
      const h = glyphAt(e); if (!h) return;
      e.stopPropagation(); e.preventDefault();
      if (e.shiftKey) {        // shift+click: add / remove this district from the selection
        const cur = [...selectedSet()];
        selectDistricts(cur.includes(h.code) ? cur.filter(c => c !== h.code) : [...cur, h.code]); return;
      }
      const kind = RG.concl.type === 'beyond' ? 'beyond' : 'worst';
      logEv('glyph_click', { deso: h.code, versions: h.versions.length === 1 ? h.versions[0] : h.versions.length });
      if (!(RG.concl.type === kind && RG.concl.deso === h.code)) {
        RG.deso = h.code; RG.concl = { type: kind, deso: h.code }; RG.pin = null; RG.lens = null; RG.data = null;
        await refresh();
      }
      if (h.versions.length === 1 && RG.data) {
        const i = h.versions[0], s = SPECS[i];
        RG.cell = i; RG.pin = i; setLens({ kind: 'set', versions: [i], label: `pinned version ${specText(s)}`, sticky: true });
        await applyToFave(s); rgRender();
      }
    }, true);
  }
  // grid side of map → grid hover: outline the versions under the pointer in the big grid
  function markGridCells(versions) {
    const g = RG._geom; if (!g || !g.svg) return;
    g.svg.selectAll('.rg-mapmark').remove();
    if (!versions || !versions.length) return;
    const L = rgLayout();
    const xs = versions.map(i => rgPos(L, SPECS[i]));
    const x0 = Math.min(...xs.map(p => p[0])), x1 = Math.max(...xs.map(p => p[0])) + 1, y0 = Math.min(...xs.map(p => p[1])), y1 = Math.max(...xs.map(p => p[1])) + 1;
    g.svg.append('rect').attr('class', 'rg-mapmark').attr('x', g.left + x0 * g.cs - 2).attr('y', g.top + y0 * g.cs - 2)
      .attr('width', (x1 - x0) * g.cs + 4).attr('height', (y1 - y0) * g.cs + 4).attr('fill', 'none')
      .attr('stroke', css('--sel')).attr('stroke-width', 2.5).style('pointer-events', 'none');
  }

  // Click a cell: FAVE takes the settings it has (travel mode, services, counting unit) and
  // recomputes; the district layer shows the EXACT version (including the access measure,
  // need weighting and service weights FAVE's own controls cannot express).
  async function applyToFave(sp) {
    const took = [], only = [];
    try {
      const unit = sp.unit === 'resident' ? 'residents' : 'buildings';
      if (typeof setInequalityUnit === 'function' && (typeof fairInequalityUnit !== 'function' || fairInequalityUnit() !== unit)) await setInequalityUnit(unit, { recompute: false });
      took.push(`counted per ${unit === 'residents' ? 'urban resident' : 'building'}`);
      const cats = RG.meta.bundles[sp.bundle] || [];
      let changed = false;
      document.querySelectorAll('.poi-check').forEach(c => { const on = cats.includes(c.dataset.cat); if (c.checked !== on) { c.checked = on; changed = true; } });
      took.push(`services: ${optLabel('bundle', sp.bundle)}`);
      if (typeof setFairnessTravelMode === 'function') setFairnessTravelMode(sp.mode, { recompute: false });
      document.querySelectorAll('button[data-mode]').forEach(b => b.setAttribute('data-active', b.dataset.mode === sp.mode ? 'true' : 'false'));
      took.push(optLabel('mode', sp.mode));
      const first = document.querySelector('.poi-check');
      if (first) first.dispatchEvent(new Event('change', { bubbles: true }));       // one (debounced) recompute
      else if (typeof recomputeFairnessAfterWhatIf === 'function') recomputeFairnessAfterWhatIf();
      for (const d of ['measure', 'need', 'weights']) only.push(`${DEC_LABEL(d)} ${optLabel(d, sp[d])}`);
      if (sp.unit === 'log_pop') only.push('log-resident weights');
    } catch (e) { console.warn('[reasonGrid] apply failed', e); }
    RG.applied = { took, only };
  }

  async function requestSharedLayout() {
    const key = `${RG.city}|${[...RG.beliefs.A].sort()}|${RG.useB ? [...RG.beliefs.B].sort() : ''}`;
    if ((RG.shared && RG.shared.key === key) || RG.sharedBusy === key) return;
    RG.sharedBusy = key; RG.shared = null;
    try {
      const s = await api('shared_layout', { city: RG.city, beliefs: [...RG.beliefs.A], pins: {}, ...(RG.useB ? { beliefsB: [...RG.beliefs.B] } : {}) });
      if (RG.sharedBusy !== key) return;
      RG.shared = { ...s, key };
      if (RG.mode === 'opt' && !RG.userPickedMode) RG.mode = 'shared';
      if (RG.open && RG.data && !RG.loading) rgRender();
    } catch (e) { console.warn('[reasonGrid] shared layout failed', e); }
    if (RG.sharedBusy === key) RG.sharedBusy = false;
  }

  async function runScenario() {
    const wi = collectWhatIf();
    const nAdd = Object.values(wi.added).reduce((a, l) => a + l.length, 0);
    if (!nAdd && !wi.changed.length) { RG.error = 'No what-if edits on the map yet. Add a facility or change a building first.'; renderAll(); return; }
    RG.loading = `Re-running all versions with ${nAdd} added facilit${nAdd === 1 ? 'y' : 'ies'}…`; RG.error = null; renderAll();
    try {
      RG.scenario = await api('scenario', { city: RG.city, whatif: wi });
      RG.concl = { type: 'whatif', scenario: RG.scenario.scenario };
    } catch (e) { RG.error = String(e.message || e); RG.loading = ''; renderAll(); return; }
    refresh();
  }

  function setConcl(type) {
    logEv('statement', { to: type });
    if (type === 'worst' || type === 'beyond') RG.concl = { type, deso: Array.isArray(RG.concl.deso) ? RG.concl.deso : (RG.deso || null) };
    else if (type === 'prorich') RG.concl = { type };
    else RG.concl = { type: 'whatif', scenario: RG.scenario?.scenario || null };
    RG.data = null; RG.error = null; refresh();
  }

  // ---------------- shared statement controls (tab + overlay) ----------------
  function statementHTML() {
    const types = [['prorich', 'Access favours richer'], ['worst', 'District worst-served'], ['beyond', 'District beyond target'], ['whatif', 'What-if helps']];
    let h = `<div class="rg-stmt">${types.map(([t, l]) => `<button class="rg-btn ${RG.concl.type === t ? 'on' : ''}" data-ct="${t}">${l}</button>`).join('')}</div>`;
    const b = RG.baseline;
    if (RG.concl.type === 'worst' || RG.concl.type === 'beyond') {
      const key = RG.concl.type, rows = (b?.districts || []).slice().sort((x, y) => (y[key] ?? 0) - (x[key] ?? 0));
      h += `<div class="rg-stmt"><select class="rg-sel" data-deso>
        ${Array.isArray(RG.concl.deso) ? `<option value="" selected>${RG.concl.deso.length} districts selected on the map</option>` : `<option value="">${rows.length ? 'choose a district, or click a building on the map' : '…'}</option>`}
        ${rows.map(r => `<option value="${r.deso}" ${RG.concl.deso === r.deso ? 'selected' : ''}>${r.deso} · true in ${fmtPct(r[key])} of A's versions</option>`).join('')}</select></div>`;
    }
    if (RG.concl.type === 'whatif') {
      const s = RG.scenario;
      h += `<div class="rg-stmt"><button class="rg-btn on" data-scen>${s ? 'Re-run with the current edits' : 'Use the current what-if edits'}</button>
        ${s ? `<span class="rg-q">${s.n_added} added, ${s.n_removed} removed/changed · FAVE default ${s.index.toUpperCase()} ${s.default_before.toFixed(3)} → ${s.default_after.toFixed(3)}</span>` : ''}</div>`;
    }
    return h;
  }
  function bindStatement(root) {
    root.querySelectorAll('[data-ct]').forEach(b => b.onclick = () => setConcl(b.dataset.ct));
    const ds = root.querySelector('select[data-deso]');
    if (ds) ds.onchange = () => { if (ds.value) { RG.deso = ds.value; RG.concl = { ...RG.concl, deso: ds.value }; refresh(); } };
    const sc = root.querySelector('[data-scen]'); if (sc) sc.onclick = runScenario;
  }

  function frameVerdict(box) {
    if (!box || !RG.data) return null;
    let n = 0, t = 0;
    SPECS.forEach((sp, i) => { if (Object.entries(box).every(([d, o]) => o.includes(sp[d]))) { n++; t += RG.data.holds[i]; } });
    return { n, t, word: t === n ? 'certain' : t === 0 ? 'never' : 'depends on other choices' };
  }
  const WORD = { certain: 'always true', never: 'always false', depends: 'depends on other choices' };
  const wordHTML = v => { const k = v.word.split(' ')[0]; return `<b class="rg-w-${k}">${WORD[k]}</b>`; };
  // "always false — in all 576 versions A accepts" / "true in 3 of 576 versions A accepts"
  const frameLine = (v, who) => `${wordHTML(v)} <span class="rg-q">— ${v.t === 0 || v.t === v.n ? `in all ${v.n} versions ${who} accepts` : `true in ${v.t} of the ${v.n} versions ${who} accepts`}</span>`;

  // ---------------- inspector tab: short summary ----------------
  function renderTab() {
    const pane = document.getElementById('reasonGridPane'); if (!pane) return;
    if (!RG.meta) {
      pane.innerHTML = `<p class="ramp-help">${RG.error ? `<span class="rg-err">${esc(RG.error)}</span><br>Is the backend running on ${esc(API_BASE)}?` : 'Loading…'}</p>`;
      return;
    }
    const M = RG.meta;
    let h = `<h3 class="section-title">Robustness</h3>
      <p class="ramp-help">Does the verdict hold in all ${M.n_specs.toLocaleString()} reasonable versions of the model?</p>
      ${statementHTML()}`;
    if (RG.error) h += `<div class="rg-err">${esc(RG.error)}</div>`;
    if (RG.loading) h += `<p class="ramp-help"><i>${esc(RG.loading)}</i></p>`;
    else if (RG.data) {
      const g = RG.data, vA = frameVerdict(g.boxA), vB = RG.useB ? frameVerdict(g.boxB) : null;
      const fs = faveSetting(), ci = specIndex(fs.spec);
      const tot = g.holds.reduce((a, x) => a + x, 0);
      h += `<div class="rg-sum"><div class="rg-sum-c">"${esc(conclText(RG.concl))}"</div>
        <div><span class="rg-sw" style="border-color:${PCOL.A}"></span>${esc(M.frames.A?.label || 'A')}: ${frameLine(vA, 'A')}</div>
        ${vB ? `<div><span class="rg-sw rg-dash" style="border-color:${PCOL.B}"></span>${esc(M.frames.B?.label || 'B')}: ${frameLine(vB, 'B')}</div>` : ''}
        <div>All versions: <span class="rg-q">${tot} of ${g.holds.length} true</span></div>
        <div>★ FAVE now: <b>${ci >= 0 ? (g.holds[ci] ? 'true' : 'false') : '?'}</b></div></div>`;
    } else if (RG.concl.type !== 'prorich') {
      h += `<p class="ramp-help">${RG.concl.type === 'whatif' ? 'Make what-if edits on the map, then press the button.' : 'Choose a district or click a building.'}</p>`;
    }
    h += `<button class="rg-open" data-open ${RG.data ? '' : 'disabled'}>Open Reason Grid</button>`;
    if (M.frames_placeholder) h += `<p class="ramp-help">Planner frames are placeholders.</p>`;
    pane.innerHTML = h;
    bindStatement(pane);
    const ob = pane.querySelector('[data-open]'); if (ob) ob.onclick = openOverlay;
  }

  // ---------------- full view (port of the prototype page) ----------------
  function ensureOverlay() {
    if (ov()) return ov();
    const el = document.createElement('div');
    el.id = 'rgOverlay'; el.hidden = true;
    el.innerHTML = `<header class="rgo-head"><h1 id="rgoTitle">Reason Grid</h1>
        <div id="rgoStmt"></div><div id="rgoCond"></div><button class="rgo-x" aria-label="Close" title="Close (Esc)">×</button></header>
      <div class="rgo-panel"><p class="rg-q" id="rgoHelp"></p>
        <div id="rzBeliefs"></div><div id="rgConcl"></div><div id="rgMapLegend" class="rg-maplegend"></div>
        <div class="cleangrid"><div id="rgGrid"></div><div id="rgSide"></div></div></div>`;
    document.body.appendChild(el);
    el.querySelector('.rgo-x').onclick = closeOverlay;
    return el;
  }
  // The grid docks on the left; FAVE's map stays live on the right (linked both ways).
  // keep the zoom; shift the map so the city sits in the part the panel leaves visible
  function fitMapToCity(open = true) {
    try {
      if (typeof map === 'undefined' || !map?.easeTo) return;
      const w = open ? (ov()?.getBoundingClientRect().width || 0) : 0;
      map.easeTo({ padding: { left: w, top: 0, right: 0, bottom: 0 }, duration: 600 });
    } catch (e) { /* map not ready */ }
  }
  function openOverlay() {
    if (!RG.data) return;
    ensureOverlay().hidden = false; RG.open = true; document.body.setAttribute('data-rg-open', 'true');
    const insp = document.getElementById('inspector');
    if (insp && insp.getAttribute('data-open') === 'true') { RG.reopenInspector = true; document.getElementById('inspectorCloseBtn')?.click(); }
    renderOverlay(); setLens(null); fitMapToCity();
  }
  function closeOverlay() {
    const o = ov(); if (o) o.hidden = true; RG.open = false; RG.lens = null; RG.pin = null; hideTip(); clearGlyphs(); renderMapKey();
    document.body.removeAttribute('data-rg-open');
    if (typeof updateLayers === 'function') updateLayers();
    fitMapToCity(false);
    if (RG.reopenInspector) { RG.reopenInspector = false;
      if (document.getElementById('inspector')?.getAttribute('data-open') !== 'true') document.getElementById('rail-inspector')?.click(); }
  }

  function renderOverlay() {
    const o = ov(); if (!o || o.hidden) return;
    const M = RG.meta;
    o.querySelector('#rgoStmt').innerHTML = statementHTML(); bindStatement(o.querySelector('#rgoStmt'));
    o.querySelector('#rgoTitle').textContent = RG.study ? 'Robustness view' : RG.cond === 'list' ? 'Model versions (baseline)' : RG.cond === 'ordered' ? 'Model versions (solver order)' : 'Reason Grid';
    const cw = o.querySelector('#rgoCond');
    cw.innerHTML = RG.study ? '' : `<span class="rg-q">Condition</span> <button class="rg-btn ${!BASE() ? 'on' : ''}" data-cond="grid">Reason Grid</button><button class="rg-btn ${RG.cond === 'ordered' ? 'on' : ''}" data-cond="ordered" title="solver order, no reason blocks">Ordered only</button><button class="rg-btn ${RG.cond === 'list' ? 'on' : ''}" data-cond="list">Baseline</button>`;
    cw.querySelectorAll('[data-cond]').forEach(b => b.onclick = () => {
      RG.cond = b.dataset.cond; try { localStorage.setItem('rg-cond', RG.cond); } catch (e) {}
      RG.filters = {}; RG.show = 'all'; RG.hiReason = null; RG.pin = null; RG.lens = null; logEv('condition'); renderOverlay(); setLens(null);
    });
    if (BASE()) o.querySelector('#rgoHelp').innerHTML = `Each square is <b>one of ${M.n_specs.toLocaleString()} model versions</b>, ordered by its settings (bands top and left). Dark = the statement is <b>true</b> in that version.
      Use the <b>filters</b> to show only some versions, and the <b>table</b> for the smallest reasons (settings that make the statement true). ★ = FAVE's current setting. <b>Click a square</b> to run that version in FAVE and on the map.`;
    else o.querySelector('#rgoHelp').innerHTML = `Each square is <b>one of ${M.n_specs.toLocaleString()} model versions</b>, placed by its settings (bands top and left). Dark = the statement is <b>true</b> in that version.
      Each numbered block is a smallest reason. <b style="color:${PCOL.A}">Blue frame</b> = what ${esc(M.frames.A?.label || 'planner A')} accepts${RG.useB ? `, <b style="color:${PCOL.B}">pink dashed</b> = ${esc(M.frames.B?.label || 'planner B')}` : ''}; all dark inside = <b>certain</b>.
      ★ = FAVE's current setting. <b>Click a square</b> to run that version in FAVE and on the map.`;
    renderBeliefs();
    renderMapLegend();
    if (RG.loading || !RG.data) {
      o.querySelector('#rgConcl').innerHTML = `<div class="rzh">${esc(conclText(RG.concl))}</div>`;
      o.querySelector('#rgGrid').innerHTML = `<p class="rg-q">${esc(RG.loading || RG.error || '')}</p>`;
      o.querySelector('#rgSide').innerHTML = ''; return;
    }
    rgRender();
  }

  function renderBeliefs() {
    const el = ov().querySelector('#rzBeliefs'), M = RG.meta;
    const row = p => `<div class="rzh" style="color:${PCOL[p]}">${esc(M.frames[p]?.label || 'Planner ' + p)} accepts${M.frames_placeholder ? ' <span class="rg-q">(placeholder)</span>' : ''}</div>` +
      Object.entries(M.beliefs).map(([k, b]) => `<label class="rzb" style="--pc:${PCOL[p]}"><input type="checkbox" data-p="${p}" data-b="${k}" ${RG.beliefs[p].has(k) ? 'checked' : ''}> ${esc(b.label)}</label>`).join('');
    const sum = p => [...RG.beliefs[p]].map(b => esc(M.beliefs[b]?.label || b)).join(', ') || 'everything';
    let h = `<div class="rg-planners"><button class="rzbtn" id="rgPl">${RG.showPlanners ? 'Hide planners ▴' : 'Planners ▾'}</button>
      <span><b style="color:${PCOL.A}">${esc(M.frames.A?.label || 'A')}</b>: ${sum('A')}</span>${RG.useB ? ` <span><b style="color:${PCOL.B}">${esc(M.frames.B?.label || 'B')}</b>: ${sum('B')}</span>` : ''}
      ${M.frames_placeholder ? '<span class="rg-q">(placeholders)</span>' : ''}</div>`;
    if (RG.showPlanners) {
      h += `<div class="rg-chips">${row('A')}<label class="rzb rzcmp"><input type="checkbox" id="rzCompare" ${RG.useB ? 'checked' : ''}> Compare with a second planner</label>${RG.useB ? row('B') : ''}</div>`;
    }
    el.innerHTML = h;
    el.querySelector('#rgPl').onclick = () => { RG.showPlanners = !RG.showPlanners; renderBeliefs(); if (RG.data && !RG.loading) rgRender(); };
    if (!RG.showPlanners) return;
    el.querySelectorAll('input[data-b]').forEach(i => i.onchange = () => { const S = RG.beliefs[i.dataset.p]; i.checked ? S.add(i.dataset.b) : S.delete(i.dataset.b); refresh(); });
    el.querySelector('#rzCompare').onchange = e => { RG.useB = e.target.checked; refresh(); };
  }

  // ---- grid geometry (verbatim from the prototype) ----
  function rgLayout() {
    if (RG.cond === 'list') return RG.data.default_layout;
    if (RG.study || RG.cond === 'ordered') return RG.shared ? RG.shared.layout : RG.data.layout;   // locked in study mode (C3)
    return RG.mode === 'shared' && RG.shared ? RG.shared.layout : RG.mode === 'plain' ? RG.data.default_layout : RG.data.layout; }
  function rgPos(L, spec) {
    let x = 0, y = 0;
    for (const d of L.X) x = x * L.levels[d].length + L.levels[d].indexOf(spec[d]);
    for (const d of L.Y) y = y * L.levels[d].length + L.levels[d].indexOf(spec[d]);
    return [x, y];
  }
  const prodLen = (L, ds) => ds.reduce((a, d) => a * L.levels[d].length, 1);
  function rgRuns(L, order, box) {
    const n = prodLen(L, order), out = []; let start = -1;
    for (let i = 0; i <= n; i++) {
      let inside = i < n;
      if (inside) { let r = i; for (let k = order.length - 1; k >= 0; k--) { const d = order[k], m = L.levels[d].length, o = L.levels[d][r % m]; r = Math.floor(r / m);
        if (box[d] && !box[d].includes(o)) { inside = false; break; } } }
      if (inside && start < 0) start = i; if (!inside && start >= 0) { out.push([start, i]); start = -1; }
    }
    return out;
  }
  function rgRects(L, box) { const rx = rgRuns(L, L.X, box), ry = rgRuns(L, L.Y, box); return rx.flatMap(a => ry.map(b => [a, b])); }
  const reasonBox = r => Object.fromEntries(Object.entries(r.reason).map(([d, o]) => [d, [o]]));

  function rgConcl() {
    ov().querySelector('#rgConcl').innerHTML = `<div class="rzh">Statement: "${esc(conclText(RG.concl))}"</div>`;
  }

  function rgRender() {
    rgConcl();
    const g = RG.data, L = rgLayout(), el = ov().querySelector('#rgGrid'); el.innerHTML = '';
    const nx = prodLen(L, L.X), ny = prodLen(L, L.Y), CH = 6.2;
    const maxLen = d => Math.max(...L.levels[d].map(o => optLabel(d, o).length));
    const avail = Math.max(420, el.clientWidth - 10);
    let cs = 4;
    const geo = c => {
      const xb = L.X.map((d, k) => { const span = prodLen(L, L.X.slice(k + 1)) * c, need = maxLen(d) * CH + 4;
        return { d, span, mode: span >= need ? 'h' : span >= 11 ? 'v' : 'c', size: span >= need ? 17 : span >= 11 ? Math.min(78, need + 2) : 9 }; });
      const yb = L.Y.map((d, k) => { const span = prodLen(L, L.Y.slice(k + 1)) * c;
        return { d, span, mode: span >= 11 ? 'h' : 'c', size: span >= 11 ? maxLen(d) * CH + 8 : 9 }; });
      const nameH = Math.max(...L.Y.map(d => DEC_LABEL(d).length)) * CH + 8;
      return { xb, yb, top: Math.max(nameH, xb.reduce((a, b) => a + b.size, 0)) + 2, left: yb.reduce((a, b) => a + b.size, 0) + 2 };
    };
    const availH = Math.max(380, window.innerHeight - (el.getBoundingClientRect().top || 200) - 20);
    // every level keeps a text label: cells never go below 11 px (the grid scrolls instead)
    for (let c = 18; c >= 11; c--) { cs = c; const G = geo(c); if (G.left + nx * c + 110 <= avail && (G.top + ny * c <= availH || c <= 14)) break; }
    const { xb, yb, top, left } = geo(cs), xTop = top - xb.reduce((a, b) => a + b.size, 0);
    const W = left + nx * cs + 110, H = top + ny * cs + 2;
    const svg = d3.select(el).append('svg').attr('width', W).attr('height', H).style('display', 'block');
    RG._geom = { svg, left, top, cs }; scheduleGlyphs();
    const T = (x, y, txt, rot, anchor) => svg.append('text').attr('x', x).attr('y', y).attr('dy', '.35em').attr('text-anchor', anchor || 'middle')
      .attr('transform', rot ? `rotate(-90 ${x} ${y})` : null).style('font-size', '10.5px').style('fill', css('--ink')).style('pointer-events', 'none').text(txt);
    let yy = xTop;
    xb.forEach(({ d, span, mode, size }, k) => {
      const m = L.levels[d].length, reps = prodLen(L, L.X.slice(0, k));
      for (let o = 0; o < reps; o++) for (let j = 0; j < m; j++) {
        const x0 = left + (o * m + j) * span, opt = L.levels[d][j];
        svg.append('rect').attr('x', x0).attr('y', yy).attr('width', Math.max(0, span - .5)).attr('height', size - 1)
          .attr('fill', DEC_COLOR[d]).attr('fill-opacity', .15 + .45 * (j / Math.max(1, m - 1)))
          .on('mousemove', e => showTip(e, `<b>${DEC_LABEL(d)}</b>: ${esc(optLabel(d, opt))}`)).on('mouseleave', hideTip);
        if (mode === 'h') T(x0 + span / 2, yy + size / 2, optLabel(d, opt));
        if (mode === 'v') T(x0 + span / 2, yy + size - 3, optLabel(d, opt), true, 'start');
      }
      svg.append('text').attr('x', left + nx * cs + 6).attr('y', yy + size / 2).attr('dy', '.35em').style('font-size', '11.5px').style('font-weight', 600)
        .style('fill', DEC_COLOR[d]).text(DEC_LABEL(d));
      yy += size;
    });
    let xx = 0;
    yb.forEach(({ d, span, mode, size }, k) => {
      const m = L.levels[d].length, reps = prodLen(L, L.Y.slice(0, k));
      for (let o = 0; o < reps; o++) for (let j = 0; j < m; j++) {
        const y0 = top + (o * m + j) * span, opt = L.levels[d][j];
        svg.append('rect').attr('x', xx).attr('y', y0).attr('width', size - 1).attr('height', Math.max(0, span - .5))
          .attr('fill', DEC_COLOR[d]).attr('fill-opacity', .15 + .45 * (j / Math.max(1, m - 1)))
          .on('mousemove', e => showTip(e, `<b>${DEC_LABEL(d)}</b>: ${esc(optLabel(d, opt))}`)).on('mouseleave', hideTip);
        if (mode === 'h') T(xx + size / 2, y0 + span / 2, optLabel(d, opt));
      }
      svg.append('text').attr('transform', `rotate(-90 ${xx + size / 2} ${top - 4})`).attr('x', xx + size / 2).attr('y', top - 4).attr('dy', '.35em')
        .style('font-size', '11.5px').style('font-weight', 600).style('fill', DEC_COLOR[d]).text(DEC_LABEL(d));
      xx += size;
    });
    // --- cells
    const TC = css('--worst'), F = css('--line');
    const inBox = (sp, box) => !!box && Object.entries(box).every(([d, opts]) => opts.includes(sp[d]));
    const hiBox = BASE() && RG.hiReason != null && g.reasons[RG.hiReason] ? reasonBox(g.reasons[RG.hiReason]) : null;
    const focusOK = BASE() ? (sp => passFilter(sp) && (!hiBox || inBox(sp, hiBox)))
      : sp => RG.focus === 'none' ? true : RG.focus === 'A' ? inBox(sp, g.boxA) : RG.focus === 'B' ? inBox(sp, g.boxB) : (inBox(sp, g.boxA) || inBox(sp, g.boxB));
    const cells = svg.append('g');
    SPECS.forEach((s, i) => {
      const [x, y] = rgPos(L, s), fo = focusOK(s) ? 1 : .13;
      cells.append('rect').attr('x', left + x * cs).attr('y', top + y * cs).attr('width', cs - (cs > 6 ? .6 : 0)).attr('height', cs - (cs > 6 ? .6 : 0))
        .attr('fill', g.holds[i] ? TC : F).attr('fill-opacity', (g.holds[i] ? .9 : .7) * fo)
        .on('mousemove', e => showTip(e, `${Object.keys(RG.meta.decisions).map(d => `${DEC_LABEL(d)}: <b>${esc(optLabel(d, s[d]))}</b>`).join('<br>')}<br>statement: <b>${g.holds[i] ? 'TRUE' : 'false'}</b><br><i>click: run this version in FAVE</i>`))
        .on('mouseenter', () => { if (!RG.pin) setLens({ kind: 'set', versions: [i], label: `version ${specText(s)}` }); })
        .on('mouseleave', () => { hideTip(); if (!RG.pin) setLens(null); })
        .style('cursor', 'pointer').on('click', async () => {
          RG.cell = i; RG.pin = i; logEv('cell_click', { version: i });
          setLens({ kind: 'set', versions: [i], label: `pinned version ${specText(s)}`, sticky: true });
          await applyToFave(s); rgRender();
        });
    });
    // --- outer group separators
    const sepX = prodLen(L, L.X.slice(1)), sepY = prodLen(L, L.Y.slice(1));
    for (let i = sepX; i < nx; i += sepX) svg.append('line').attr('x1', left + i * cs).attr('x2', left + i * cs).attr('y1', top).attr('y2', top + ny * cs).attr('stroke', css('--panel')).attr('stroke-width', 2);
    for (let i = sepY; i < ny; i += sepY) svg.append('line').attr('y1', top + i * cs).attr('y2', top + i * cs).attr('x1', left).attr('x2', left + nx * cs).attr('stroke', css('--panel')).attr('stroke-width', 2);
    const frame = (box, color, w, dash, fill) => rgRects(L, box).forEach(([a, b]) => svg.append('rect')
      .attr('x', left + a[0] * cs).attr('y', top + b[0] * cs).attr('width', (a[1] - a[0]) * cs).attr('height', (b[1] - b[0]) * cs)
      .attr('fill', fill || 'none').attr('stroke', color).attr('stroke-width', w).attr('stroke-dasharray', dash || null).style('pointer-events', 'none'));
    if (BASE()) { drawStar(svg, L, left, top, cs); baselineSide(); return; }
    // --- reasons: thin outlines (top 8), thick for the highlighted one
    const tag = (box, k) => { const rr = rgRects(L, box); if (!rr.length) return; const [a, b] = rr[0];
      const gx = left + a[0] * cs + 1, gy = top + b[0] * cs + 1;
      svg.append('rect').attr('x', gx).attr('y', gy).attr('width', 13).attr('height', 12).attr('rx', 3).attr('fill', css('--ink')).style('pointer-events', 'none');
      svg.append('text').attr('x', gx + 6.5).attr('y', gy + 6).attr('dy', '.35em').attr('text-anchor', 'middle').style('font-size', '9px').style('font-weight', 700).style('fill', css('--panel')).style('pointer-events', 'none').text(k + 1); };
    const NR = Math.min(8, g.reasons.length);
    if (RG.showReasons) for (let k = 0; k < NR; k++) { frame(reasonBox(g.reasons[k]), css('--panel'), 3.2, null); frame(reasonBox(g.reasons[k]), css('--ink'), 1.4, null); }
    if (RG.hiReason != null) { frame(reasonBox(g.reasons[RG.hiReason]), css('--panel'), 5, null); frame(reasonBox(g.reasons[RG.hiReason]), css('--ink'), 2.8, null, 'rgba(255,255,255,.15)'); }
    if (RG.showReasons) for (let k = 0; k < NR; k++) tag(reasonBox(g.reasons[k]), k);
    if (RG.hiReason != null && RG.hiReason >= NR) tag(reasonBox(g.reasons[RG.hiReason]), RG.hiReason);
    // --- planner frames
    frame(g.boxA, PCOL.A, 2.5, null);
    if (g.boxB) frame(g.boxB, PCOL.B, 2.5, '6 3');
    // --- agenda votes: slice reached after step k
    if (RG.agenda && RG.step >= 0) {
      const vb = {}; RG.agenda.steps.slice(0, RG.step + 1).forEach(s => { vb[s.decision] = [s.option]; });
      frame(vb, css('--sel'), 2, '2 2', 'rgba(250,204,21,.18)');
    }
    // --- concession: the shrunk frame
    if (RG.concede) ['A', 'B'].forEach(p => { const c = RG.concede[p]; if (c && c.options && c.options[0]) frame(c.options[0].keep, PCOL[p], 4, '1 3'); });
    drawStar(svg, L, left, top, cs);
    rgSide();
  }
  // ★ FAVE's current setting + clicked cell (both conditions)
  function drawStar(svg, L, left, top, cs) {
    const di = specIndex(faveSetting().spec);
    if (di >= 0) {
      const [sx, sy] = rgPos(L, SPECS[di]);
      svg.append('text').attr('x', left + sx * cs + cs / 2).attr('y', top + sy * cs + cs / 2).attr('text-anchor', 'middle').attr('dy', '.36em')
        .style('font-size', Math.max(9, cs * 1.1) + 'px').style('fill', css('--ink')).style('stroke', css('--panel')).style('stroke-width', '2px').style('paint-order', 'stroke').style('pointer-events', 'none').text('★');
    }
    if (RG.cell != null) { const [cx, cy] = rgPos(L, SPECS[RG.cell]); svg.append('rect').attr('x', left + cx * cs - 1).attr('y', top + cy * cs - 1).attr('width', cs + 2).attr('height', cs + 2).attr('fill', 'none').attr('stroke', css('--sel')).attr('stroke-width', 2.5).style('pointer-events', 'none'); }
  }

  // ---------------- baseline condition ----------------
  // Same data and the same facts in text as the Reason Grid condition, without its visual
  // technique: plain-order grid (no reason blocks, no planner frames, no solver layout),
  // a filter per decision (a filterable multiverse grid), and the smallest reasons as a
  // sortable text table (rule list). The map link is identical in both conditions.
  function passFilter(sp) {
    const g = RG.data;
    if (RG.keepBox && !inBoxG(sp, RG.keepBox)) return false;
    if (RG.show === 'A' && !inBoxG(sp, g.boxA)) return false;
    if (RG.show === 'B' && !(g.boxB && inBoxG(sp, g.boxB))) return false;
    return Object.entries(RG.filters).every(([d, o]) => !o || sp[d] === o);
  }
  function baselineSide() {
    const g = RG.data, M = RG.meta, el = ov().querySelector('#rgSide'), decs = Object.keys(M.decisions);
    const lab = p => esc(M.frames[p]?.label || 'Planner ' + p);
    const shown = SPECS.map((sp, i) => i).filter(i => passFilter(SPECS[i]));
    const nTrue = shown.reduce((a, i) => a + g.holds[i], 0);
    let h = `<div class="legend"><span><span class="sw" style="background:${css('--worst')}"></span>true</span><span><span class="sw" style="background:${css('--line')}"></span>false</span><span>★ FAVE now</span></div>`;
    h += `<div class="rzbox"><b>Filter versions</b>
      <div class="rg-filters"><label>Show <select data-show><option value="all">all versions</option><option value="A" ${RG.show === 'A' ? 'selected' : ''}>${lab('A')} accepts</option>${g.boxB ? `<option value="B" ${RG.show === 'B' ? 'selected' : ''}>${lab('B')} accepts</option>` : ''}</select></label>
      ${decs.map(d => `<label>${esc(DEC_LABEL(d))} <select data-flt="${d}"><option value="">any</option>${M.decisions[d].map(o => `<option value="${o}" ${RG.filters[d] === o ? 'selected' : ''}>${esc(optLabel(d, o))}</option>`).join('')}</select></label>`).join('')}</div>
      <div>Shown: <b>${shown.length}</b> versions, <b>${nTrue}</b> true (${shown.length ? Math.round(100 * nTrue / shown.length) : 0}%). <a href="#" data-clear class="rg-q">clear filters</a></div></div>`;
    const vA = frameVerdict(g.boxA), vB = frameVerdict(g.boxB);
    h += `<div class="rzbox"><b>Planners</b><div>${lab('A')}: ${frameLine(vA, 'A')}</div>${vB ? `<div>${lab('B')}: ${frameLine(vB, 'B')}</div>` : ''}</div>`;
    const fs = faveSetting(), di = specIndex(fs.spec);
    h += `<div class="rzbox"><b>★ FAVE now</b>: ${Object.entries(fs.spec).map(([d, o]) => chip(esc(optLabel(d, o)), DEC_COLOR[d])).join(' ')} → <b>${di >= 0 ? (g.holds[di] ? 'TRUE' : 'false') : '?'}</b>`;
    const F = RG.explain?.A?.flips;
    if (F) h += (F.unflippable || !(F.flips || []).length) ? `<div>No version that ${lab('A')} accepts says otherwise.</div>`
      : `<div>Smallest flip within ${lab('A')}'s versions: change ${F.n_changes}: ${F.flips.slice(0, 2).map(fl => Object.entries(fl).map(([d, v]) => `${esc(DEC_LABEL(d))} ${esc(optLabel(d, v.frm))} → <b>${esc(optLabel(d, v.to))}</b>`).join(', ')).join(' <i>or</i> ')}</div>`;
    h += `</div>`;
    // reasons as a table (rule list)
    const sortBy = RG.sortReasons || 'given';    // same default order as the grid condition (C4)
    const rows = g.reasons.map((r, k) => ({ r, k })).sort((a, b) => sortBy === 'given' ? a.k - b.k : sortBy === 'size' ? Object.keys(a.r.reason).length - Object.keys(b.r.reason).length || b.r.covers - a.r.covers : b.r.covers - a.r.covers);
    h += `<div class="rzsec"><b>Smallest reasons</b>: the statement is true in every version that has all settings of a row (blank = any).
      <span class="rg-q">Sort by <a href="#" data-sort="given">default</a> · <a href="#" data-sort="covers">versions</a> · <a href="#" data-sort="size">fewest settings</a>. Click a row to filter the grid to it.</span>
      <table class="rmx"><tr><th>#</th>${decs.map(d => `<th style="color:${DEC_COLOR[d]}">${esc(DEC_LABEL(d))}</th>`).join('')}<th>versions</th></tr>
      ${rows.slice(0, RG.allReasons ? 200 : 8).map(({ r, k }) => `<tr data-row="${k}" class="${RG.hiReason === k ? 'on' : ''}"><td>${k + 1}</td>${decs.map(d => `<td>${r.reason[d] ? esc(optLabel(d, r.reason[d])) : '<span class="dc">·</span>'}</td>`).join('')}<td>${r.covers}</td></tr>`).join('')}</table>
      ${g.reasons.length > 8 ? `<a href="#" id="rgAllR" class="rg-q">${RG.allReasons ? 'show top 8 only' : `show all ${g.reasons.length}`}</a>` : ''}${g.reasons.length ? '' : '<p class="rg-q">Never true in any version.</p>'}</div>`;
    h += concedeAgendaHTML(false);
    el.innerHTML = h;
    el.querySelector('[data-show]').onchange = e => { RG.show = e.target.value; logEv('filter', { show: RG.show }); rgRender(); };
    el.querySelectorAll('[data-flt]').forEach(s2 => s2.onchange = () => { RG.filters[s2.dataset.flt] = s2.value; logEv('filter', { filters: { ...RG.filters } }); rgRender(); });
    el.querySelector('[data-clear]').onclick = e => { e.preventDefault(); RG.filters = {}; RG.show = 'all'; logEv('filter_clear'); rgRender(); };
    el.querySelectorAll('[data-sort]').forEach(a => a.onclick = e => { e.preventDefault(); RG.sortReasons = a.dataset.sort; baselineSide(); });
    const arb = el.querySelector('#rgAllR'); if (arb) arb.onclick = e => { e.preventDefault(); RG.allReasons = !RG.allReasons; baselineSide(); };
    el.querySelectorAll('tr[data-row]').forEach(tr => {
      const k = +tr.dataset.row;
      tr.onmouseenter = () => { RG.hiReason = k; logEv('reason_hover', { reason: k }); if (!RG.pin) setLens({ kind: 'set', versions: versionsIn(reasonBox(g.reasons[k])), label: `reason ${k + 1}` }); rgRender(); };
      tr.onmouseleave = () => { RG.hiReason = null; if (!RG.pin) setLens(null); rgRender(); };
      tr.onclick = () => { RG.filters = { ...g.reasons[k].reason }; RG.show = 'all'; logEv('reason_filter', { reason: k }); rgRender(); };
    });
    bindConcedeAgenda(el, false);
  }

  // Smallest concession + council agenda: identical text in both conditions; only the grid
  // condition draws them (dotted frame / vote slice) and lets agenda steps colour the map.
  function concedeAgendaHTML(isGrid) {
    const g = RG.data, M = RG.meta, c = RG.concl;
    const lab = p => esc(M.frames[p]?.label || 'Planner ' + p);
    let h = '';
    h += `<details class="rzsec" ${RG.concede ? 'open' : ''}><summary><b>Smallest concession</b></summary>`;
    h += `<div><b>Smallest concession</b>: what must a planner give up so the statement becomes <b>certain</b> for them?<br>
      <button class="rzbtn ${RG.concedePol ? 'on' : ''}" data-cp="1">make it certain TRUE</button> <button class="rzbtn ${!RG.concedePol ? 'on' : ''}" data-cp="0">make it certain FALSE</button>
      <button class="rzbtn" id="rgConcede">Compute</button>`;
    if (RG.concede) {
      for (const p of ['A', 'B']) { const C = RG.concede[p]; if (!C) continue;
        h += `<div style="margin-top:6px"><b style="color:${PCOL[p]}">${lab(p)}</b>: `;
        if (C.error) h += esc(C.error);
        else if (C.already) h += `nothing to give up, it is already certain (${C.kept_versions} versions).`;
        else if (C.impossible) h += `impossible: no accepted version supports it.`;
        else { const o = C.options[0];
          h += `give up <b>${o.removed.length}</b> option${o.removed.length > 1 ? 's' : ''}: ${o.removed.map(r => `${chip(DEC_LABEL(r.decision), DEC_COLOR[r.decision])} ${esc(optLabel(r.decision, r.option))}`).join(', ')}.
            Keeps <b>${o.kept_versions}</b> of ${o.of} versions ${isGrid ? '(dotted frame on the grid)' : `<a href="#" data-keep="${p}" class="rg-q">${RG.keepP === p ? 'show all again' : 'show these on the grid'}</a>`}${o.as_beliefs.length ? `; in value terms this is like also accepting ${o.as_beliefs.map(b => chip(esc(M.beliefs[b]?.label || b), BELIEF_COLOR)).join(' or ')}` : ''}.
            ${o.kept_versions / o.of < .1 ? '<br><i>Very costly: almost nothing is left. A weak case.</i>' : o.removed.length <= 2 ? '<br><i>Cheap: a small, concrete concession.</i>' : ''}`; }
        h += `</div>`; }
    }
    h += `</div></details>`;
    // agenda
    const A = RG.agenda;
    if (A && !A.error && RG.useB) {
      h += `<details class="rzsec" ${RG.step >= 0 ? 'open' : ''}><summary><b>Council agenda</b></summary>`;
      h += `<div><b>Council agenda</b>: ${lab('A')} and ${lab('B')} disagree on <b>${A.n_disputes}</b> things (${A.n_area_disputes} districts on/off the worst-served shortlist${A.verdict_dispute ? ` + the rich/poor verdict, A: ${A.verdict.A}, B: ${A.verdict.B}` : ''}). They already agree on ${A.n_both} districts.
        Votes on options <b>both</b> accept, best first${isGrid ? ' (click to show the slice on the grid)' : ''}:`;
      h += A.steps.map((s, k) => `<div class="rgstep ${RG.step === k ? 'on' : ''}" data-s="${k}">${k + 1}. Vote ${chip(DEC_LABEL(s.decision), DEC_COLOR[s.decision], true)} = <b>${esc(optLabel(s.decision, s.option))}</b> → <b>${s.resolved}</b> of ${A.n_disputes} settled
        <span class="rg-q">(A keeps ${s.versions_A}, B keeps ${s.versions_B} versions)</span></div>`).join('') || '<p class="rg-q">No single vote helps.</p>';
      if (A.clashes.length) h += `<div class="rzbox bad"><b>Value clash, no vote can settle it:</b> ${A.clashes.map(cl => `${chip(DEC_LABEL(cl.decision), DEC_COLOR[cl.decision], true)} A allows ${cl.A.map(o => esc(optLabel(cl.decision, o))).join('/')}, B allows ${cl.B.map(o => esc(optLabel(cl.decision, o))).join('/')}`).join('; ')}.
        ${A.n_disputes - (A.steps.length ? A.steps[A.steps.length - 1].resolved : A.resolved_before)} dispute(s) remain${A.unresolved_verdict ? ', including the rich/poor verdict' : ''}. Only a concession (above) can move them.</div>`;
      h += `</div></details>`;
    } else if (!g.boxB) h += `<div class="rzsec rg-q">Tick "Compare with a second planner" to get the council agenda.</div>`;
    return h;
  }
  const inBoxG = (sp, box) => !!box && Object.entries(box).every(([d, opts]) => opts.includes(sp[d]));
  function rgSide() {
    const g = RG.data, M = RG.meta, el = ov().querySelector('#rgSide'), c = RG.concl;
    const lab = p => esc(M.frames[p]?.label || 'Planner ' + p);
    let h = `<div class="legend"><span><span class="sw" style="background:${css('--worst')}"></span>true</span><span><span class="sw" style="background:${css('--line')}"></span>false</span>
      <span><span class="sw" style="background:none;border:2px solid ${PCOL.A}"></span>${lab('A')}</span>${g.boxB ? `<span><span class="sw" style="background:none;border:2px dashed ${PCOL.B}"></span>${lab('B')}</span>` : ''}<span>★ FAVE now</span></div>`;
    // focus + what each frame says
    const vA = frameVerdict(g.boxA), vB = frameVerdict(g.boxB);
    h += `<div class="rzbox"><b>Focus</b>
      ${['both', 'A', 'B', 'none'].filter(f => g.boxB || !['B', 'both'].includes(f)).map(f => `<button class="rzbtn ${RG.focus === f ? 'on' : ''}" data-f="${f}">${f === 'both' ? 'A and B' : f === 'none' ? 'everything' : 'planner ' + f}</button>`).join(' ')}
      <div style="margin-top:4px"><b style="color:${PCOL.A}">Inside ${lab('A')}'s frame</b>: ${frameLine(vA, 'A')}${g.frame_pieces ? ` <span class="rg-q">(frame in ${g.frame_pieces[0]} piece${g.frame_pieces[0] > 1 ? 's' : ''})</span>` : ''}</div>
      ${vB ? `<div><b style="color:${PCOL.B}">Inside ${lab('B')}'s frame</b>: ${frameLine(vB, 'B')}${g.frame_pieces && g.frame_pieces[1] ? ` <span class="rg-q">(frame in ${g.frame_pieces[1]} piece${g.frame_pieces[1] > 1 ? 's' : ''})</span>` : ''}</div>` : ''}
      <div class="rg-q">Faded squares are outside the focused frame(s), so you only judge what is bright.</div></div>`;
    // FAVE now
    const fs = faveSetting(), di = specIndex(fs.spec);
    h += `<div class="rzbox"><b>★ FAVE now</b>: ${Object.entries(fs.spec).map(([d, o]) => chip(esc(optLabel(d, o)), DEC_COLOR[d])).join(' ')} → <b>${di >= 0 ? (g.holds[di] ? 'TRUE' : 'false') : '?'}</b>
      ${fs.notes.length ? `<div class="rg-q">Nearest version: ${esc(fs.notes.join('; '))}.</div>` : ''}
      ${RG.applied && RG.pin != null && RG.pin >= 0 ? `<div class="rg-applied">Clicked version sent to FAVE: ${esc(RG.applied.took.join(', '))}. The map's district layer shows the exact version; FAVE's buildings cannot express ${esc(RG.applied.only.join(', '))}.</div>` : ''}`;
    const F = RG.explain?.A?.flips;
    if (F) {
      if (F.unflippable || !(F.flips || []).length) h += `<div>No version in ${lab('A')}'s frame says otherwise. <b>FAVE's verdict is safe.</b></div>`;
      else h += `<div>Smallest flip within ${lab('A')}'s frame: change <b>${F.n_changes}</b> setting${F.n_changes > 1 ? 's' : ''}${F.n_alternatives > 1 ? ` (${F.n_alternatives} ways)` : ''}:<br>` +
        F.flips.slice(0, 2).map(fl => Object.entries(fl).map(([d, v]) => `${chip(DEC_LABEL(d), DEC_COLOR[d])} ${esc(optLabel(d, v.frm))} → <b>${esc(optLabel(d, v.to))}</b>`).join(' &nbsp; ')).join('<div class="or">or</div>') + `</div>`;
    }
    h += `</div>`;
    // layout toggle + the measurable claim
    if (!RG.study) h += `<div class="rzbox"><b>Layout</b>
      <button class="rzbtn ${RG.mode === 'shared' ? 'on' : ''}" data-l="shared" ${RG.shared ? '' : 'disabled title="being computed (about a minute, once per city)"'}>one layout for all${RG.shared ? '' : ' …'}</button>
      <button class="rzbtn ${RG.mode === 'opt' ? 'on' : ''}" data-l="opt">best for this statement</button>
      <button class="rzbtn ${RG.mode === 'plain' ? 'on' : ''}" data-l="plain">plain order</button><br>
      Pieces needed to draw all ${g.reasons.length} smallest reasons + ${g.boxB ? 2 : 1} frame${g.boxB ? 's' : ''}:
      plain order <b>${g.frag_default}</b> · best for this statement <b>${g.frag_opt}</b> (lower bound ${g.frag_ideal}).
      ${RG.shared ? `<br>One layout for all ${RG.shared.n_statements} statements (city verdict + districts certain for a planner): <b>${RG.shared.frag}</b> pieces vs ${RG.shared.frag_plain} plain (lower bound ${RG.shared.frag_ideal}). It does not reshuffle when you switch statement.` : ''}
      <div class="rg-q">Fewer pieces = each reason is one block you can see. Layout found by <b>${esc(g.solver)}</b>${g.proven ? ', <b>proven optimal</b>' : ''} under the option-family rules, in ${(g.opt_ms / 1000).toFixed(1)} s.</div></div>`;
    // reasons list
    h += `<div class="rzsec"><b>Smallest reasons</b> (over all versions): the statement is true whenever a reason's settings hold. The numbered ones are outlined on the grid; hover any to highlight it.
      <label style="display:block"><input type="checkbox" id="rgShowR" ${RG.showReasons ? 'checked' : ''}> show the top ${Math.min(8, g.reasons.length)} on the grid</label>`;
    h += g.reasons.length ? g.reasons.slice(0, RG.allReasons ? 200 : 8).map((r, k) => `<div class="rgr ${RG.hiReason === k ? 'on' : ''}" data-r="${k}"><b>${k + 1}.</b> ${
        Object.entries(r.reason).map(([d, o]) => chip(esc(optLabel(d, o)), DEC_COLOR[d], true)).join(' ') || '<i>always true</i>'} <span class="rg-q">${r.covers} versions</span></div>`).join('')
      + (g.reasons.length > 8 ? `<a href="#" id="rgAllR" class="rg-q">${RG.allReasons ? 'show top 8 only' : `show all ${g.reasons.length}`}</a>` : '') : '<p class="rg-q">Never true in any version.</p>';
    h += `</div>`;
    // clicked cell
    if (RG.cell != null) { const s = SPECS[RG.cell];
      h += `<div class="rzsec"><b>Clicked version</b>: ${Object.keys(M.decisions).map(d => chip(esc(optLabel(d, s[d])), DEC_COLOR[d])).join(' ')}<br>statement <b>${g.holds[RG.cell] ? 'TRUE' : 'false'}</b>. ${
        g.holds[RG.cell] ? 'Reasons that cover it: ' + (g.reasons.map((r, k) => [r, k]).filter(([r]) => Object.entries(r.reason).every(([d, o]) => s[d] === o)).map(([, k]) => `#${k + 1}`).join(', ') || 'none listed') : ''}</div>`; }
    // concession
    h += concedeAgendaHTML(true);
    el.innerHTML = h;
    el.querySelectorAll('button[data-f]').forEach(b => b.onclick = () => { RG.focus = b.dataset.f; rgRender(); });
    const arb = el.querySelector('#rgAllR'); if (arb) arb.onclick = e => { e.preventDefault(); RG.allReasons = !RG.allReasons; rgSide(); };
    const srb = el.querySelector('#rgShowR'); if (srb) srb.onchange = () => { RG.showReasons = srb.checked; rgRender(); };
    const lensReason = k => setLens({ kind: 'set', versions: versionsIn(reasonBox(g.reasons[k])), label: `reason ${k + 1} (${Object.values(g.reasons[k].reason).map(o => optLabel('', o)).join(' + ')})` });
    el.querySelectorAll('[data-r]').forEach(d => {
      d.onmouseenter = () => { RG.hiReason = +d.dataset.r; logEv('reason_hover', { reason: +d.dataset.r }); if (!RG.pin) lensReason(+d.dataset.r); rgRender(); };
      d.onclick = d.onmouseenter;
      d.onmouseleave = () => { RG.hiReason = null; if (!RG.pin) setLens(null); rgRender(); };
    });
    el.querySelectorAll('button[data-l]').forEach(b => b.onclick = () => { RG.mode = b.dataset.l; RG.userPickedMode = true; rgRender(); });
    bindConcedeAgenda(el, true);
  }
  function bindConcedeAgenda(el, isGrid) {
    const g = RG.data;
    el.querySelectorAll('button[data-cp]').forEach(b => b.onclick = () => { RG.concedePol = b.dataset.cp === '1'; RG.concede = null; RG.keepBox = null; RG.keepP = null; rgRender(); });
    el.querySelectorAll('[data-keep]').forEach(a => a.onclick = e => { e.preventDefault(); const p = a.dataset.keep;
      if (RG.keepP === p) { RG.keepBox = null; RG.keepP = null; } else { RG.keepBox = RG.concede[p].options[0].keep; RG.keepP = p; }
      logEv('concede_show', { planner: RG.keepP }); rgRender(); });
    el.querySelectorAll('[data-s]').forEach(d => d.onclick = () => {
      RG.step = RG.step === +d.dataset.s ? -1 : +d.dataset.s; logEv('agenda_step', { step: RG.step });
      if (RG.step >= 0) { const vb = {}; RG.agenda.steps.slice(0, RG.step + 1).forEach(s2 => { vb[s2.decision] = [s2.option]; });
        const both = versionsIn(vb).filter(i => (inBoxG(SPECS[i], g.boxA) || (g.boxB && inBoxG(SPECS[i], g.boxB))));
        RG.pin = -1; setLens({ kind: 'set', versions: both, label: `after vote${RG.step ? 's' : ''} 1–${RG.step + 1}, versions either planner accepts`, sticky: true });
      } else { RG.pin = null; setLens(null); }
      if (!isGrid) { if (RG.step >= 0) { const vb = {}; RG.agenda.steps.slice(0, RG.step + 1).forEach(s2 => { vb[s2.decision] = s2.option; }); RG.filters = vb; } else RG.filters = {}; }
      rgRender();
    });
    const cb = el.querySelector('#rgConcede'); if (cb) cb.onclick = async () => {
      cb.textContent = 'Computing…';
      logEv('concede', { polarity: RG.concedePol });
      try { RG.concede = await api('concede', { ...ctx(), concl: { ...RG.concl, polarity: RG.concedePol } }); }
      catch (e) { RG.error = String(e.message || e); }
      rgRender();
    };
  }

  function renderAll() { renderTab(); if (RG.open) renderOverlay(); }

  // ---------------- wiring ----------------
  const tabActive = () => document.querySelector('#inspector .insp-pane[data-tab="robustness"]')?.getAttribute('data-active') === 'true'
    && document.getElementById('inspector')?.getAttribute('data-open') === 'true';

  window.faveReasonGrid = {
    /** Debug/test: glyph boxes on the map (container pixels). */
    glyphHits: () => GL.hit.map(h => ({ ...h })),
    /** Inspector refreshed / tab switched. */
    onTab() { if (!tabActive()) return; if (!RG.meta || RG.city !== cityKey()) refresh(); else renderTab(); },
    /** A building was clicked: its DeSO becomes the district of the district verdicts. */
    setDeso(deso) {
      if (!deso || deso === RG.deso) return;
      RG.deso = String(deso);
      if (RG.concl.type === 'worst' || RG.concl.type === 'beyond') { RG.concl = { ...RG.concl, deso: RG.deso }; if (tabActive() || RG.open) refresh(); }
    },
    /** FAVE's setting changed (travel mode, unit, services): only the ★ moves. */
    notifySettingChanged() { if (RG.data && !RG.loading) renderAll(); },
    refresh, open: openOverlay, close: closeOverlay, mapLayer,
    /** Study: download the interaction log as JSON. */
    exportLog() {
      const blob = new Blob([JSON.stringify(RG.log, null, 1)], { type: 'application/json' });
      const a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = `reason-grid-log-${RG.cond}-${Date.now()}.json`; a.click();
    },
    setCondition(c) { if (c === 'grid' || c === 'list' || c === 'ordered') { RG.cond = c; if (RG.open) renderOverlay(); } },
  };

  document.addEventListener('DOMContentLoaded', () => {
    if (!document.getElementById('rgTip')) {
      const t = document.createElement('div'); t.id = 'rgTip'; t.className = 'rg-tip'; t.hidden = true; document.body.appendChild(t);
    }
    document.getElementById('fairnessTravelMode')?.addEventListener('change', () => window.faveReasonGrid.notifySettingChanged());
    document.getElementById('citySelect')?.addEventListener('change', () => { RG.data = null; if (tabActive() || RG.open) setTimeout(refresh, 0); });
    document.addEventListener('keydown', e => { if (e.key === 'Escape' && RG.open) { if (GL.lassoOn || GL.lassoPath) setLasso(false); else closeOverlay(); } });
    let rt = 0; window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => { if (RG.open && RG.data && !RG.loading) rgRender(); }, 150); });
  });
})();
