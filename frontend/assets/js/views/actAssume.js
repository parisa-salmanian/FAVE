// "Act or Assume?" — exact frontier of city actions vs conceded planner statements (backend api/robustness/actassume.py).
//
// Claim (N-1): every single closure of an unprotected pharmacy leaves at most X poorer residents without a pharmacy
// within reach. Each version of the model is coloured by WHY the claim holds there:
//   true as is (grey) · made true by action (orange) · still false (white) · assumed away (hatched).
// The same three-state encoding is used in the ladder, the version grid and the map.
// Ladder: rungs = number of actions k; left = action tokens (same site, same column, joined across rungs),
// right = option chips per equally cheap statement (dark = conceded by every statement = core assumption).
// Buy back: click a conceded chip to refuse that assumption -> the ladder is re-solved and the price is shown.
(function () {
  const AA = {
    meta: null, city: null, open: false, frame: 'A_city', K: { A_city: 8, B_vgr: 6, all: 6 }, keep: {},
    data: {}, base: {}, rung: null, vsel: null, fp: null, busy: 0, err: null, hoverAlt: null, buy: null,
  };
  const COL = { asis: '#cbd5e1', acted: '#f97316', false: '#ffffff', assumed: 'url(#aaHatch)' };
  const TYPE = { protect: { sym: '⛨', label: 'protect (keep open)', col: '#15803d' },
                 add_vc: { sym: '+', label: 'add at a vårdcentral', col: '#2563eb' },
                 add_retail: { sym: '▪', label: 'add at a retail centre', col: '#7c3aed' } };
  const AXL = { mode: 'mode', target: 'target (min)', speed: 'walk km/h', poverty: 'who is poor', closure: 'closure unit', X: 'max stranded' };
  const OPTL = { 'walk+transit': 'walk+tram/bus', areatype: 'SCB area type 1–2', quartile: 'income quartile', third: 'income third',
                 pharmacy: 'one pharmacy', centrum: 'whole centrum' };
  const esc = s => String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const ol = o => OPTL[o] || (typeof o === 'number' && o >= 1000 ? o.toLocaleString('sv-SE') : String(o));
  const cityKey = () => document.getElementById('citySelect')?.value || 'vaxjo';
  const ov = () => document.getElementById('aaOverlay');
  const cur = () => AA.data[AA.frame];

  async function api(path, body) {
    const r = await fetch(`${API_BASE}/robustness/actassume/${path}`, body ? {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) } : {});
    let j = null; try { j = await r.json(); } catch {}
    if (!r.ok) throw new Error((j && (j.detail || j.error)) || `HTTP ${r.status}`);
    return j;
  }

  // ---------------- entry in the Robustness tab ----------------
  async function refreshEntry() {
    const el = document.getElementById('actAssumeEntry'); if (!el) return;
    const city = cityKey();
    if (AA.city !== city) { AA.city = city; AA.meta = null; AA.data = {}; AA.base = {}; AA.keep = {};
      try { AA.meta = await api(`meta?city=${encodeURIComponent(city)}`); } catch (e) { AA.meta = { available: false, error: e.message }; } }
    if (!AA.meta?.available) {
      el.innerHTML = `<div class="aa-entry"><b>Act or Assume?</b> <span class="rg-q">— baked for Göteborg only (pharmacy backup, N-1).</span></div>`; return;
    }
    el.innerHTML = `<div class="aa-entry"><b>Act or Assume?</b>
      <p class="rg-q">${esc(AA.meta.claim)} Which pharmacies must we keep open or add — and what must we assume — for the claim to hold?</p>
      <button class="rg-open" data-aa-open>Open Act or Assume?</button></div>`;
    el.querySelector('[data-aa-open]').onclick = openView;
  }

  // ---------------- overlay ----------------
  function ensureOverlay() {
    if (ov()) return ov();
    const el = document.createElement('div'); el.id = 'aaOverlay'; el.hidden = true;
    el.innerHTML = `<header class="aa-head"><h1>Act or Assume?</h1><div id="aaClaim" class="aa-claim"></div>
        <div id="aaFrames" class="aa-frames"></div><button class="aa-x" aria-label="Close" title="Close (Esc)">×</button></header>
      <div class="aa-body">
        <div id="aaBuy" class="aa-buy" hidden></div>
        <div class="aa-row"><div class="aa-col-main"><h3>Ladder <span class="rg-q">— rungs = number of actions; left: which sites, right: what must be assumed</span></h3><div id="aaLadder"></div></div>
          <div class="aa-col-side"><h3>Frontier <span class="rg-q">(all frames)</span></h3><div id="aaOverview"></div><div id="aaLegend"></div></div></div>
        <div class="aa-row"><div class="aa-col-main"><h3>Versions <span class="rg-q">— why the claim holds in each version at the selected rung</span></h3><div id="aaGrid"></div></div>
          <div class="aa-col-side"><h3>Selected rung</h3><div id="aaInfo"></div></div></div>
      </div><div id="aaTip" class="aa-tip" hidden></div>`;
    document.body.appendChild(el);
    el.querySelector('.aa-x').onclick = closeView;
    document.addEventListener('keydown', e => { if (e.key === 'Escape' && AA.open) closeView(); });
    return el;
  }
  async function openView() {
    ensureOverlay().hidden = false; AA.open = true; document.body.setAttribute('data-aa-open', 'true');
    const insp = document.getElementById('inspector');
    if (insp && insp.getAttribute('data-open') === 'true') { AA.reopenInspector = true; document.getElementById('inspectorCloseBtn')?.click(); }
    fitMap(true); render();
    await loadFrame(AA.frame);
    ['A_city', 'B_vgr', 'all'].forEach(f => { if (f !== AA.frame) loadFrame(f, true); });
  }
  function closeView() {
    const o = ov(); if (o) o.hidden = true; AA.open = false; document.body.removeAttribute('data-aa-open'); AA.fp = null;
    if (typeof updateLayers === 'function') updateLayers(); fitMap(false);
    if (AA.reopenInspector) { AA.reopenInspector = false; document.getElementById('rail-inspector')?.click(); }
  }
  function fitMap(open) {
    try { if (typeof map === 'undefined' || !map?.easeTo) return;
      const w = open ? (ov()?.getBoundingClientRect().width || 0) : 0;
      const fac = AA.meta?.facilities || [];
      if (open && fac.length && map.fitBounds) {
        // frame the pharmacies in the part of the map the panel leaves visible
        const lons = fac.map(f => f.lon), lats = fac.map(f => f.lat);
        map.fitBounds([[Math.min(...lons), Math.min(...lats)], [Math.max(...lons), Math.max(...lats)]],
          { padding: { left: w + 30, top: 70, right: 30, bottom: 60 }, duration: 600 });
      } else map.easeTo({ padding: { left: w, top: 0, right: 0, bottom: 0 }, duration: 600 });
    } catch (e) {}
  }

  async function loadFrame(frame, quiet) {
    const key = frame; if (AA.base[key] && !Object.keys(AA.keep).length) { AA.data[key] = AA.base[key]; if (!quiet) selectDefault(); render(); return; }
    AA.busy++; if (!quiet) render();
    try {
      const d = await api('frontier', { city: AA.city, frame, K: AA.K[frame] || 6, keep: frame === AA.frame ? AA.keep : {} });
      AA.data[frame] = d; if (!Object.keys(d.keep || {}).length) AA.base[frame] = d;
      if (!quiet) selectDefault();
    } catch (e) { AA.err = e.message; }
    AA.busy--; render();
  }
  function selectDefault() {
    const d = cur(); if (!d) return;
    const r = d.rungs.find(r => r.feasible); AA.rung = r ? r.k : 0; pickVersion();
  }
  function rungObj() { const d = cur(); return d ? d.rungs.find(r => r.k === AA.rung) : null; }
  function pickVersion() {
    const d = cur(), r = rungObj(); if (!d || !r || !r.feasible) { AA.vsel = null; AA.fp = null; updateMap(); return; }
    let i = r.states.indexOf('acted'); if (i < 0) i = r.states.indexOf('asis'); if (i < 0) i = r.states.findIndex(s => s !== 'assumed');
    AA.vsel = i < 0 ? 0 : i; loadFootprint();
  }
  async function loadFootprint() {
    const d = cur(), r = rungObj(); if (!d || AA.vsel == null) return;
    const v = d.versions[AA.vsel]; const ver = {}; ['mode', 'target', 'speed', 'poverty', 'closure', 'X'].forEach((a, i) => ver[a] = v[i]);
    const acts = r && r.feasible ? r.actions : [];
    try {
      AA.fp = await api('footprint', { city: AA.city, version: ver, add: acts.filter(a => a.type !== 'protect').map(a => a.i), protect: acts.filter(a => a.type === 'protect').map(a => a.i) });
      AA.fp.actions = acts;
    } catch (e) { AA.fp = null; AA.err = e.message; }
    updateMap(); renderInfo();
  }

  // ---------------- buy back an assumption ----------------
  async function buyBack(axis, opt) {
    const before = rungObj(); const prevK = before?.k; const prevC = before?.feasible ? before.conceded : Infinity;
    AA.keep = { ...AA.keep, [axis]: [...new Set([...(AA.keep[axis] || []), opt])] };
    AA.busy++; render();
    try {
      const d = await api('frontier', { city: AA.city, frame: AA.frame, K: Math.max(AA.K[AA.frame] || 6, 8), keep: AA.keep });
      AA.data[AA.frame] = d;
      // the cheapest rung that keeps the refused option WITHOUT assuming more than before (the exchange rate);
      // if none, the first rung that keeps it at all
      const r = d.rungs.find(x => x.feasible && x.k >= (prevK || 0) && x.conceded <= prevC)
        || d.rungs.find(x => x.feasible && x.k >= (prevK || 0)) || d.rungs.find(x => x.feasible);
      const fromActs = new Set((before?.actions || []).map(a => `${a.type}${a.i}`));
      AA.buy = { axis, opt, from: prevK, to: r ? r.k : null, conceded: r ? r.conceded : null, prevC,
                 newActs: r ? r.actions.filter(a => !fromActs.has(`${a.type}${a.i}`)).map(a => a.name) : [] };
      AA.rung = r ? r.k : (prevK || 0); pickVersion();
    } catch (e) { AA.err = e.message; }
    AA.busy--; render();
  }
  function resetBuy() { AA.keep = {}; AA.buy = null; AA.data[AA.frame] = AA.base[AA.frame]; selectDefault(); render(); }

  // ---------------- render ----------------
  function render() {
    const o = ov(); if (!o || o.hidden) return;
    o.querySelector('#aaClaim').innerHTML = `${esc(AA.meta?.claim || '')} <span class="rg-q">Göteborg · pharmacies (Läkemedelsverket register) · GTFS weekday · frames are placeholders until planners confirm them</span>`;
    const fr = AA.meta?.frames || {};
    o.querySelector('#aaFrames').innerHTML = ['A_city', 'B_vgr', 'all'].map(f =>
      `<button class="rg-btn ${AA.frame === f ? 'on' : ''}" data-f="${f}">${esc(fr[f]?.label || f)}</button>`).join('') + (AA.busy ? ' <span class="rg-q">solving…</span>' : '');
    o.querySelectorAll('[data-f]').forEach(b => b.onclick = () => { AA.frame = b.dataset.f; AA.keep = {}; AA.buy = null; AA.hoverAlt = null; loadFrame(AA.frame); });
    const bb = o.querySelector('#aaBuy');
    if (AA.buy || Object.keys(AA.keep).length) {
      const b = AA.buy, refused = Object.entries(AA.keep).map(([a, os]) => os.map(x => `<b>${esc(AXL[a] || a)} = ${esc(ol(x))}</b>`).join(', ')).join(', ');
      const extra = b && b.newActs && b.newActs.length ? ` — new: ${b.newActs.map(esc).join(', ')}` : '';
      const price = b && b.to != null ? (b.to === b.from ? (b.conceded <= b.prevC ? `costs <b>no extra action</b> (k = ${b.to})` : `can only be kept at k = ${b.to} by assuming <b>more</b> elsewhere (${b.conceded} options)`)
        : `costs <b>${b.to - (b.from || 0)} more action${b.to - (b.from || 0) === 1 ? '' : 's'}</b> (k ${b.from} → ${b.to}, assuming ${b.conceded} option${b.conceded === 1 ? '' : 's'})${extra}`) : 'is <b>not reachable</b> with up to ' + Math.max(AA.K[AA.frame] || 6, 8) + ' actions';
      bb.hidden = false; bb.innerHTML = `Refusing to assume ${refused} ${price}. <button class="rg-btn" data-reset>Accept again</button>`;
      bb.querySelector('[data-reset]').onclick = resetBuy;
    } else bb.hidden = true;
    renderLadder(); renderOverview(); renderGrid(); renderInfo(); renderLegend();
    if (AA.err) { o.querySelector('#aaInfo').insertAdjacentHTML('afterbegin', `<p class="rg-err">${esc(AA.err)}</p>`); AA.err = null; }
  }

  function renderLegend() {
    const el = ov().querySelector('#aaLegend');
    el.innerHTML = `<div class="aa-leg">${[['asis', 'true as is'], ['acted', 'made true by the actions'], ['false', 'still false'], ['assumed', 'assumed away (conceded)']].map(([k, t]) =>
      `<span><i class="aa-sw ${k}"></i>${t}</span>`).join('')}
      ${Object.values(TYPE).map(t => `<span><b style="color:${t.col}">${t.sym}</b> ${t.label}</span>`).join('')}
      <span><i class="aa-chip core"></i>conceded by every cheapest statement</span><span><i class="aa-chip alt"></i>conceded in this statement only</span></div>`;
  }

  function renderLadder() {
    const el = ov().querySelector('#aaLadder'), d = cur();
    if (!d) { el.innerHTML = `<p class="rg-q">${AA.busy ? 'Solving the exact frontier…' : ''}</p>`; return; }
    const axes = Object.keys(d.axes), rungs = d.rungs;
    // site columns in order of first appearance
    const sites = []; const sk = a => `${a.type === 'protect' ? 'p' : 'c'}${a.i}`;
    rungs.forEach(r => (r.actions || []).forEach(a => { if (!sites.find(s => s.key === sk(a))) sites.push({ key: sk(a), a }); }));
    const SW = 24, LW = Math.max(120, sites.length * SW + 46), CH = 15, CG = 3, AXG = 10;
    const axW = axes.map(a => d.axes[a].reduce((w, o) => w + Math.max(22, 6.2 * ol(o).length + 8) + CG, 0));
    const RW = axW.reduce((s, w) => s + w + AXG, 0);
    const rowH = r => (r.feasible ? Math.max(1, r.alternatives.length) * (CH + 3) + 10 : 26);
    let y = 34; const ys = rungs.map(r => { const y0 = y; y += rowH(r) + 4; return y0; });
    const W = LW + RW + 130, H = y + 4;
    const svg = d3.create('svg').attr('width', W).attr('height', H).attr('class', 'aa-ladder');
    const defs = svg.append('defs');
    defs.append('pattern').attr('id', 'aaHatchL').attr('width', 6).attr('height', 6).attr('patternUnits', 'userSpaceOnUse').attr('patternTransform', 'rotate(45)')
      .append('line').attr('x1', 0).attr('y1', 0).attr('x2', 0).attr('y2', 6).attr('stroke', '#94a3b8').attr('stroke-width', 2);
    // column headers
    svg.append('text').attr('x', 4).attr('y', 14).attr('class', 'aa-h').text('k');
    svg.append('text').attr('x', 26).attr('y', 14).attr('class', 'aa-h').text('actions (same site = same column)');
    let x = LW + 10; axes.forEach((a, ai) => { svg.append('text').attr('x', x).attr('y', 14).attr('class', 'aa-h').text(AXL[a] || a); x += axW[ai] + AXG; });
    let x2 = LW + 10; axes.forEach((a, ai) => { let cx = x2; d.axes[a].forEach(o => { const w = Math.max(22, 6.2 * ol(o).length + 8);
      svg.append('text').attr('x', cx + w / 2).attr('y', 28).attr('text-anchor', 'middle').attr('class', 'aa-oh').text(ol(o)); cx += w + CG; }); x2 += axW[ai] + AXG; });
    // nesting lines
    sites.forEach((s, si) => {
      const cx = 30 + si * SW + SW / 2; let prev = null;
      rungs.forEach((r, ri) => { const has = r.feasible && r.actions.some(a => sk(a) === s.key); const cy = ys[ri] + 13;
        if (has && prev != null) svg.append('line').attr('x1', cx).attr('x2', cx).attr('y1', prev).attr('y2', cy).attr('class', 'aa-nest');
        prev = has ? cy : null; });
    });
    rungs.forEach((r, ri) => {
      const g = svg.append('g').attr('transform', `translate(0,${ys[ri]})`).attr('class', 'aa-rung' + (r.k === AA.rung ? ' sel' : ''))
        .style('cursor', r.feasible ? 'pointer' : 'default').on('click', () => { if (!r.feasible) return; AA.rung = r.k; AA.hoverAlt = null; pickVersion(); render(); });
      g.append('rect').attr('x', 0).attr('y', 0).attr('width', W - 4).attr('height', rowH(r)).attr('class', 'aa-rbg');
      g.append('text').attr('x', 6).attr('y', 17).attr('class', 'aa-k').text(r.k);
      if (!r.feasible) {
        g.append('rect').attr('x', 24).attr('y', 3).attr('width', W - 32).attr('height', 20).attr('fill', 'url(#aaHatchL)').attr('opacity', .55);
        g.append('text').attr('x', LW + 10).attr('y', 17).attr('class', 'aa-wall').text('no assumption suffices with ' + r.k + ' action' + (r.k === 1 ? '' : 's'));
        return;
      }
      r.actions.forEach(a => { const si = sites.findIndex(s => s.key === sk(a)), t = TYPE[a.type] || TYPE.add_vc;
        g.append('text').attr('x', 30 + si * SW + SW / 2).attr('y', 18).attr('text-anchor', 'middle').attr('class', 'aa-tok').attr('fill', t.col).text(t.sym)
          .on('mousemove', e => tip(e, `<b>${esc(t.label)}</b><br>${esc(a.name)}`)).on('mouseleave', hideTip); });
      if (!r.actions.length) g.append('text').attr('x', 30).attr('y', 17).attr('class', 'rg-q').text('— no action');
      const core = r.core_conceded || {};
      r.alternatives.forEach((al, ai2) => {
        const yy = 5 + ai2 * (CH + 3); let cx0 = LW + 10;
        const rowG = g.append('g').on('mouseenter', () => { if (r.k === AA.rung) { AA.hoverAlt = ai2; renderGrid(); } }).on('mouseleave', () => { if (r.k === AA.rung) { AA.hoverAlt = null; renderGrid(); } });
        axes.forEach((a, axi) => { let cx = cx0; d.axes[a].forEach(o => {
          const w = Math.max(22, 6.2 * ol(o).length + 8), kept = al.box[a].includes(o), isCore = (core[a] || []).includes(o);
          const refused = (AA.keep[a] || []).includes(o);
          const c = rowG.append('rect').attr('x', cx).attr('y', yy).attr('width', w).attr('height', CH).attr('rx', 3)
            .attr('class', 'aa-c ' + (kept ? (refused ? 'kept refused' : 'kept') : isCore ? 'core' : 'alt'));
          if (!kept && r.k === AA.rung) c.style('cursor', 'pointer').on('click', ev => { ev.stopPropagation(); buyBack(a, o); })
            .on('mousemove', e => tip(e, `<b>Assumed away:</b> ${esc(AXL[a] || a)} = ${esc(ol(o))}<br><i>click to refuse this assumption and see what it costs in actions</i>`)).on('mouseleave', hideTip);
          cx += w + CG; }); cx0 += axW[axi] + AXG; });
        if (al.text === 'nothing assumed') rowG.append('text').attr('x', LW + RW + 16).attr('y', yy + 11).attr('class', 'aa-ok').text(r.actions.length ? 'true by action alone' : 'true as is');
      });
    });
    el.innerHTML = ''; el.appendChild(svg.node());
  }

  function renderOverview() {
    const el = ov().querySelector('#aaOverview'); const fr = ['A_city', 'B_vgr', 'all'];
    const W = 300, H = 170, m = { l: 34, r: 8, t: 44, b: 26 };
    const maxK = Math.max(...fr.map(f => (AA.base[f]?.rungs.length || 1) - 1), 1);
    const maxC = Math.max(1, ...fr.flatMap(f => (AA.base[f]?.rungs || []).filter(r => r.feasible).map(r => r.conceded)));
    const xs = d3.scaleLinear([0, maxK], [m.l, W - m.r]), ys = d3.scaleLinear([0, maxC + 1], [H - m.b, m.t]);
    const svg = d3.create('svg').attr('width', W).attr('height', H);
    svg.append('g').attr('transform', `translate(0,${H - m.b})`).call(d3.axisBottom(xs).ticks(maxK).tickFormat(d3.format('d')));
    svg.append('g').attr('transform', `translate(${m.l},0)`).call(d3.axisLeft(ys).ticks(4).tickFormat(d3.format('d')));
    svg.append('text').attr('x', W / 2).attr('y', H - 2).attr('text-anchor', 'middle').attr('class', 'aa-h').text('actions k');
    svg.append('text').attr('transform', `translate(10,${H / 2}) rotate(-90)`).attr('text-anchor', 'middle').attr('class', 'aa-h').text('options assumed away');
    const FC = { A_city: '#c2410c', B_vgr: '#0f766e', all: '#475569' };
    fr.forEach(f => { const d = AA.base[f]; if (!d) return;
      const pts = d.rungs.filter(r => r.feasible).map(r => [xs(r.k), ys(r.conceded)]);
      svg.append('path').attr('d', d3.line()(pts)).attr('fill', 'none').attr('stroke', FC[f]).attr('stroke-width', f === AA.frame ? 3 : 1.5);
      d.rungs.forEach(r => { if (r.feasible) svg.append('circle').attr('cx', xs(r.k)).attr('cy', ys(r.conceded)).attr('r', 2 + Math.min(4, r.alternatives.length)).attr('fill', FC[f]).attr('opacity', .85)
          .style('cursor', 'pointer').on('click', () => { AA.frame = f; AA.keep = {}; AA.buy = null; AA.data[f] = AA.base[f]; AA.rung = r.k; pickVersion(); render(); });
        else svg.append('text').attr('x', xs(r.k)).attr('y', ys(maxC + 1) + 4).attr('text-anchor', 'middle').attr('fill', FC[f]).attr('font-size', 11).text('×'); });
      svg.append('text').attr('x', m.l + 6).attr('y', 11 + 12 * fr.indexOf(f)).attr('fill', FC[f]).attr('font-size', 10).attr('font-weight', f === AA.frame ? 700 : 400).text('— ' + (AA.meta?.frames?.[f]?.label || f));
    });
    el.innerHTML = ''; el.appendChild(svg.node());
    el.insertAdjacentHTML('beforeend', `<p class="rg-q">× = no assumption suffices; dot size = equally cheap statements.</p>`);
  }

  function renderGrid() {
    const el = ov().querySelector('#aaGrid'), d = cur(), r = rungObj();
    if (!d || !r) { el.innerHTML = ''; return; }
    const A = d.axes, rowsK = [], colsK = [];
    A.mode.forEach(m => A.target.forEach(t => A.speed.forEach(s => rowsK.push([m, t, s]))));
    A.poverty.forEach(p => A.closure.forEach(c => A.X.forEach(x => colsK.push([p, c, x]))));
    const idx = new Map(d.versions.map((v, i) => [v.join('|'), i]));
    const C = 15, LX = 150, TY = 64, W = LX + colsK.length * C + 10, H = TY + rowsK.length * C + 10;
    const svg = d3.create('svg').attr('width', W).attr('height', H);
    const defs = svg.append('defs');
    defs.append('pattern').attr('id', 'aaHatch').attr('width', 5).attr('height', 5).attr('patternUnits', 'userSpaceOnUse').attr('patternTransform', 'rotate(45)')
      .call(p => { p.append('rect').attr('width', 5).attr('height', 5).attr('fill', '#f1f5f9'); p.append('line').attr('x1', 0).attr('y1', 0).attr('x2', 0).attr('y2', 5).attr('stroke', '#94a3b8').attr('stroke-width', 1.6); });
    colsK.forEach((ck, j) => svg.append('text').attr('transform', `translate(${LX + j * C + C / 2 + 3},${TY - 4}) rotate(-60)`).attr('class', 'aa-gl').text(`${ol(ck[0]).split(' ')[0]} · ${ck[1] === 'centrum' ? 'ctr' : 'ph'} · ${ck[2] / 1000}k`));
    rowsK.forEach((rk, i) => svg.append('text').attr('x', LX - 4).attr('y', TY + i * C + C - 4).attr('text-anchor', 'end').attr('class', 'aa-gl').text(`${ol(rk[0])} · ${rk[1]} min · ${rk[2]} km/h`));
    const alt = AA.hoverAlt != null && r.feasible ? r.alternatives[AA.hoverAlt] : null;
    const AXO = ['mode', 'target', 'speed', 'poverty', 'closure', 'X'];
    rowsK.forEach((rk, i) => colsK.forEach((ck, j) => {
      const v = [rk[0], rk[1], rk[2], ck[0], ck[1], ck[2]], vi = idx.get(v.join('|')); if (vi == null) return;
      const st = r.feasible ? r.states[vi] : 'false';
      const inAlt = alt && AXO.every((a, q) => alt.box[a].includes(v[q]));
      svg.append('rect').attr('x', LX + j * C).attr('y', TY + i * C).attr('width', C - 1).attr('height', C - 1)
        .attr('fill', COL[st]).attr('stroke', vi === AA.vsel ? '#111827' : inAlt ? '#2563eb' : '#cbd5e1').attr('stroke-width', vi === AA.vsel ? 2.2 : inAlt ? 1.8 : .6)
        .attr('stroke-dasharray', inAlt && vi !== AA.vsel ? '3,2' : null).style('cursor', 'pointer')
        .on('click', () => { AA.vsel = vi; loadFootprint(); renderGrid(); })
        .on('mousemove', e => tip(e, `${v.map((x, q) => `${AXL[AXO[q]]}: <b>${esc(ol(x))}</b>`).join('<br>')}<br><i>${{ asis: 'true as is', acted: 'made true by the actions', false: 'still false', assumed: 'assumed away at this rung' }[st]}</i>`))
        .on('mouseleave', hideTip);
    }));
    el.innerHTML = ''; el.appendChild(svg.node());
    const cnt = s => r.feasible ? r.states.filter(x => x === s).length : 0;
    el.insertAdjacentHTML('beforeend', `<p class="rg-q">${d.versions.length} versions at k = ${r.k}: <b>${cnt('asis')}</b> true as is, <b style="color:#c2410c">${cnt('acted')}</b> made true by action, <b>${cnt('assumed')}</b> assumed away${cnt('false') ? `, ${cnt('false')} still false` : ''}. Hover a statement in the ladder to outline its versions; click a cell to see it on the map.</p>`);
  }

  function renderInfo() {
    const el = ov()?.querySelector('#aaInfo'); if (!el) return; const r = rungObj(), d = cur();
    if (!r) { el.innerHTML = ''; return; }
    if (!r.feasible) { el.innerHTML = `<p>With <b>${r.k}</b> action${r.k === 1 ? '' : 's'} no assumption inside this frame makes the claim true.</p>`; return; }
    const acts = r.actions.map(a => `<li><b style="color:${(TYPE[a.type] || {}).col}">${(TYPE[a.type] || {}).sym}</b> ${esc((TYPE[a.type] || {}).label)}: ${esc(a.name)}</li>`).join('') || '<li>no action</li>';
    const alts = r.alternatives.map(a => `<li>${esc(a.text)}</li>`).join('');
    const fp = AA.fp; let fpH = '';
    if (fp && d && AA.vsel != null) {
      const v = d.versions[AA.vsel];
      fpH = `<h4>On the map: ${esc(ol(v[0]))}, ${v[1]} min at ${v[2]} km/h, poor = ${esc(ol(v[3]))}, unit = ${esc(ol(v[4]))}, X = ${ol(v[5])}</h4>
        ${fp.worst.name ? `<p>Worst remaining closure: <b style="color:#b91c1c">✕ ${esc(fp.worst.name)}</b> strands <b>${fp.worst.poor_stranded.toLocaleString('sv-SE')}</b> poorer residents (${fp.worst.ok ? 'within' : '<b>above</b>'} the limit ${ol(v[5])}).</p>` : '<p>No closure strands anyone.</p>'}
        ${fp.protected.length ? `<p>Protected pharmacies keep their sole dependants (green dots): ${fp.protected.map(p => esc(p.name.split(' · ')[1] || p.name)).join(', ')}.</p>` : ''}`;
    }
    el.innerHTML = `<p><b>k = ${r.k}</b>: ${r.conceded ? `assume away <b>${r.conceded}</b> option${r.conceded === 1 ? '' : 's'}` : '<b>nothing assumed</b>'}.</p>
      <ul class="aa-ul">${acts}</ul>
      <p class="rg-q">${r.alternatives.length > 1 ? `${r.alternatives.length} equally cheap statements:` : 'Statement:'}</p><ul class="aa-ul">${alts}</ul>${fpH}
      <p class="rg-q">Click a dark/grey chip on this rung to refuse that assumption.</p>`;
  }

  // ---------------- map ----------------
  function updateMap() { if (typeof updateLayers === 'function') updateLayers(); }
  function mapLayers() {
    if (!AA.open || !AA.meta?.available || typeof deck === 'undefined') return [];
    const L = [], fac = AA.meta.facilities, r = rungObj(), acts = r && r.feasible ? r.actions : [];
    L.push(new deck.ScatterplotLayer({ id: 'aa-fac', data: fac, getPosition: f => [f.lon, f.lat], getRadius: 45, radiusMinPixels: 3,
      getFillColor: [100, 116, 139, 200], pickable: true, onHover: info => info.object ? tipMap(info, `pharmacy: <b>${esc(info.object.name)}</b>`) : hideTip() }));
    const fp = AA.fp;
    if (fp) {
      fp.protected.forEach((p, pi) => L.push(new deck.ScatterplotLayer({ id: 'aa-dep-' + pi, data: p.homes, getPosition: h => [h[0], h[1]],
        getRadius: h => 6 + Math.sqrt(h[2]) * 2.2, radiusMinPixels: 1.5, getFillColor: h => h[3] ? [21, 128, 61, 150] : [21, 128, 61, 60] })));
      if (fp.worst.homes?.length) L.push(new deck.ScatterplotLayer({ id: 'aa-stranded', data: fp.worst.homes, getPosition: h => [h[0], h[1]],
        getRadius: h => 6 + Math.sqrt(h[2]) * 2.6, radiusMinPixels: 2, getFillColor: h => h[3] ? [249, 115, 22, 220] : [148, 163, 184, 160] }));
      if (fp.worst.i != null) { const w = fac[fp.worst.i];
        L.push(new deck.ScatterplotLayer({ id: 'aa-worst', data: [w], getPosition: f => [f.lon, f.lat], getRadius: 160, radiusMinPixels: 9, stroked: true, filled: false,
          getLineColor: [185, 28, 28, 255], lineWidthMinPixels: 3 }));
        L.push(new deck.TextLayer({ id: 'aa-worst-t', data: [w], getPosition: f => [f.lon, f.lat], getText: () => `✕ closing strands ${fp.worst.poor_stranded.toLocaleString('sv-SE')}`,
          getSize: 13, getColor: [185, 28, 28, 255], getPixelOffset: [0, -20], characterSet: 'auto', fontWeight: 700,
          background: true, getBackgroundColor: [255, 255, 255, 220], backgroundPadding: [3, 2] })); }
    }
    const prot = acts.filter(a => a.type === 'protect').map(a => fac[a.i]);
    L.push(new deck.ScatterplotLayer({ id: 'aa-prot', data: prot, getPosition: f => [f.lon, f.lat], getRadius: 140, radiusMinPixels: 8, stroked: true, filled: false,
      getLineColor: [21, 128, 61, 255], lineWidthMinPixels: 3.5, pickable: true, onHover: info => info.object ? tipMap(info, `<b>protect</b> ${esc(info.object.name)}`) : hideTip() }));
    const added = acts.filter(a => a.type !== 'protect').map(a => ({ ...AA.meta.candidates[a.i], type: a.type }));
    L.push(new deck.ScatterplotLayer({ id: 'aa-add', data: added, getPosition: f => [f.lon, f.lat], getRadius: 120, radiusMinPixels: 8,
      getFillColor: f => f.type === 'add_retail' ? [124, 58, 237, 230] : [37, 99, 235, 230], pickable: true,
      onHover: info => info.object ? tipMap(info, `<b>${esc(TYPE[info.object.type].label)}</b><br>${esc(info.object.name)}`) : hideTip() }));
    L.push(new deck.TextLayer({ id: 'aa-add-t', data: added, getPosition: f => [f.lon, f.lat], getText: () => '+', getSize: 16, getColor: [255, 255, 255, 255], fontWeight: 800 }));
    return L;
  }

  // ---------------- tooltip ----------------
  function tip(e, html) { const t = document.getElementById('aaTip'); if (!t) return; t.innerHTML = html; t.hidden = false;
    t.style.left = Math.min(innerWidth - 300, e.clientX + 12) + 'px'; t.style.top = (e.clientY + 12) + 'px'; }
  function tipMap(info, html) { const e = info.srcEvent || {}; tip({ clientX: e.clientX || info.x, clientY: e.clientY || info.y }, html); }
  function hideTip() { const t = document.getElementById('aaTip'); if (t) t.hidden = true; }

  window.faveActAssume = { refreshEntry, mapLayers, open: openView, state: AA };
  document.addEventListener('DOMContentLoaded', () => {
    refreshEntry();
    document.getElementById('citySelect')?.addEventListener('change', () => { if (AA.open) closeView(); refreshEntry(); });
  });
})();
