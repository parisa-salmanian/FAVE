// serviceMixPanel.js — right-side panel of the "Services" map view (lib/serviceMixLens.js).
// IF-City-style sections: service list (build order), travel mode, Play build-up,
// resident groups with icons, a group × service matrix with margins (rows = income
// fifths, or the pinned districts), pinned-district comparison with the order-free
// "main barrier" bar, and an edit log of every change with its result.

const SMX_ICONS = {
  all: '<circle cx="8" cy="6" r="3"/><circle cx="17" cy="7" r="2.5"/><path d="M2.5 21c0-5.5 2.5-8.5 5.5-8.5s5.5 3 5.5 8.5zM13.5 21c0-4.5 1.5-7 3.5-7s4 2.5 4 7z"/>',
  kid: '<circle cx="12" cy="8" r="3"/><path d="M8 21c0-5 1.8-8 4-8s4 3 4 8z"/>',
  old: '<circle cx="10" cy="5.5" r="3"/><path d="M5 21c0-6.5 2.2-10 5-10s4.2 3 4.2 6.5"/><path d="M17.5 11.5v9.5" stroke="currentColor" stroke-width="2" fill="none"/>',
  low: '<circle cx="12" cy="12" r="8" fill="none" stroke="currentColor" stroke-width="2"/><path d="M12 7.5v9" stroke="currentColor" stroke-width="2"/>',
  high: '<circle cx="9" cy="13" r="6.5" fill="none" stroke="currentColor" stroke-width="2"/><circle cx="15.5" cy="10" r="6.5" fill="none" stroke="currentColor" stroke-width="2"/>',
};
const smxIcon = id => `<svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor" aria-hidden="true">${SMX_ICONS[id]}</svg>`;
const smxPct = v => !Number.isFinite(v) ? '–' : (v > 0 && v < 0.005) ? '<1%' : (v < 1 && v > 0.995) ? '>99%' : `${Math.round(v * 100)}%`;
const smxRgb = c => `rgb(${c[0]},${c[1]},${c[2]})`;
let smxLog = [];
let smxPlayTimer = null;

function smxPanelEl() {
  let el = document.getElementById('smxPanel');
  if (!el) {
    el = document.createElement('aside');
    el.id = 'smxPanel'; el.className = 'smx-panel'; el.setAttribute('aria-label', 'Services and travel modes');
    document.body.appendChild(el);
    el.addEventListener('click', smxPanelClick);
    el.addEventListener('change', smxPanelChange);
  }
  return el;
}

async function smxEnter() {
  const el = smxPanelEl(); el.hidden = false; document.body.setAttribute('data-smx-open', 'true');
  if (typeof window.activePOICats !== 'undefined' && window.activePOICats?.size) {
    const sel = [...window.activePOICats].filter(c => SMX_CATS.includes(c));
    if (sel.length && sel.length < SMX_CATS.length) { smxState.selected = new Set(sel); smxState.order = [...sel, ...SMX_CATS.filter(c => !sel.includes(c))]; }
  }
  if (typeof fairnessTravelMode !== 'undefined') { const m = normalizeTravelMode(fairnessTravelMode); if (SMX_MODES.includes(m)) smxState.mode = m; }
  el.innerHTML = `<div class="smx-head"><h2>Services &amp; travel modes</h2><button class="smx-x" data-act="close" aria-label="Close">×</button></div>
    <p class="smx-note">Computing every service by walk, transit, bike and car for every home…</p><div class="smx-progress"><span id="smxProg" style="width:0%"></span></div>`;
  const ok = await smxEnsureCodes(f => { const b = document.getElementById('smxProg'); if (b) b.style.width = `${Math.round(f * 100)}%`; });
  if (!serviceMixActive()) return;
  if (!ok) { el.querySelector('.smx-note').textContent = 'Load a city first (buildings and synthetic residents are needed).'; return; }
  if (!smxLog.length) smxLogAction('Start');
  smxRender(); smxRepaint(); if (typeof refreshLegend === 'function') refreshLegend();
}
function smxLeave() {
  const el = document.getElementById('smxPanel'); if (el) el.hidden = true;
  document.body.removeAttribute('data-smx-open');
  if (smxPlayTimer) { clearTimeout(smxPlayTimer); smxPlayTimer = null; }
  smxState.step = null;
}

// Map click in the Services view: pin / unpin the clicked home's district.
function smxHandleClick(feat) {
  const d = feat?.properties?._smxDist; if (!d) return;
  const i = smxState.pins.indexOf(d);
  if (i >= 0) smxState.pins.splice(i, 1); else { if (smxState.pins.length >= 4) smxState.pins.shift(); smxState.pins.push(d); }
  smxRender(); smxRepaint(); smxFitPins();
}
// Fly the map to the pinned districts, leaving room for the panel on the right.
function smxFitPins() {
  if (typeof map === 'undefined' || !map || !smxState.pins.length || !smxData) return;
  const feats = baseCityFC.features; let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
  for (const d of smxState.pins) for (const fi of smxIdsFor(d)) {
    let c = null; try { c = turf.centroid(feats[fi]).geometry.coordinates; } catch {}
    if (!c) continue; x0 = Math.min(x0, c[0]); y0 = Math.min(y0, c[1]); x1 = Math.max(x1, c[0]); y1 = Math.max(y1, c[1]);
  }
  if (Number.isFinite(x0)) map.fitBounds([[x0, y0], [x1, y1]], { padding: { top: 80, bottom: 80, left: 80, right: 430 }, duration: 900 });
}

function smxLogAction(label) {
  const ids = smxIdsFor(null);
  smxLog.push({ label, mode: SMX_MODE_LABEL[smxState.mode], n: smxApplied().length, v: smxShare(ids, smxState.mode) });
  if (smxLog.length > 40) smxLog.shift();
}

function smxChange(label, prevApplied) {
  if (prevApplied) smxMarkPulse(prevApplied);
  smxLogAction(label); smxRender(); smxRepaint();
  if (typeof refreshLegend === 'function') refreshLegend();
  setTimeout(smxRepaint, 950);   // let the "lost a service" pulse settle
}

function smxPanelClick(e) {
  const b = e.target.closest('[data-act]'); if (!b) return;
  const act = b.dataset.act, prev = smxApplied();
  if (act === 'close') { if (typeof setMapColorVar === 'function') setMapColorVar('fairness'); return; }
  if (act === 'mode') { smxState.mode = b.dataset.v; smxChange(`Mode: ${SMX_MODE_LABEL[smxState.mode]}`, prev); return; }
  if (act === 'color') { smxState.colorBy = b.dataset.v; smxRender(); smxRepaint(); if (typeof refreshLegend === 'function') refreshLegend(); return; }
  if (act === 'up' || act === 'down') {
    const i = smxState.order.indexOf(b.dataset.c), j = act === 'up' ? i - 1 : i + 1;
    if (j < 0 || j >= smxState.order.length) return;
    [smxState.order[i], smxState.order[j]] = [smxState.order[j], smxState.order[i]];
    smxChange(`Reorder ${SMX_CAT_LABEL[b.dataset.c]}`, prev); return;
  }
  if (act === 'group') { smxState.group = smxState.group === b.dataset.g ? null : b.dataset.g; smxRender(); smxRepaint(); return; }
  if (act === 'pin') { const d = b.dataset.d; if (!smxState.pins.includes(d)) { if (smxState.pins.length >= 4) smxState.pins.shift(); smxState.pins.push(d); } smxRender(); smxRepaint(); smxFitPins(); return; }
  if (act === 'unpin') { smxState.pins = smxState.pins.filter(d => d !== b.dataset.d); smxRender(); smxRepaint(); return; }
  if (act === 'play') { smxPlay(); return; }
}
function smxPanelChange(e) {
  const cb = e.target.closest('input[data-cat]'); if (!cb) return;
  const prev = smxApplied(), c = cb.dataset.cat;
  if (cb.checked) smxState.selected.add(c); else smxState.selected.delete(c);
  smxState.step = null;
  smxChange(`${cb.checked ? 'Add' : 'Remove'} ${SMX_CAT_LABEL[c]}`, prev);
}

function smxPlay() {
  if (smxPlayTimer) { clearTimeout(smxPlayTimer); smxPlayTimer = null; smxState.step = null; smxRender(); smxRepaint(); return; }
  const n = smxSelectedInOrder().length; if (!n) return;
  smxState.step = 0; smxLog = []; smxChange('Start (no service)', null);
  const next = () => {
    if (smxState.step >= n) { smxPlayTimer = null; smxState.step = null; smxRender(); return; }
    const prev = smxApplied(); smxState.step++;
    smxChange(`+ ${SMX_CAT_LABEL[smxApplied()[smxApplied().length - 1]]}`, prev);
    smxPlayTimer = setTimeout(next, 2200);
  };
  smxPlayTimer = setTimeout(next, 900);
}

// ---------- rendering ----------
function smxCellColor(v, ref) {
  if (!Number.isFinite(v)) return 'transparent';
  const d = v - ref, a = Math.min(1, Math.abs(d) / 0.3);
  return d >= 0 ? `rgba(46,160,90,${0.12 + 0.6 * a})` : `rgba(214,72,48,${0.12 + 0.6 * a})`;
}
function smxGroupBars(ids, clickable = false) {
  return SMX_GROUPS.map(g => {
    const s = smxShare(ids, smxState.mode, g.w);
    const col = !Number.isFinite(s) ? '#999' : s >= 0.8 ? 'var(--good, #3a9b64)' : s >= 0.5 ? '#e6a700' : '#d64830';
    const inner = `${smxIcon(g.id)}<span>${g.label}</span>
      <div class="smx-track"><div class="smx-fill" style="width:${(s || 0) * 100}%;background:${col}"></div></div><b>${smxPct(s)}</b>`;
    if (!clickable) return `<div class="smx-grp" title="${g.label}: ${smxPct(s)} reach all selected services">${inner}</div>`;
    const on = smxState.group === g.id;
    return `<button class="smx-grp smx-grp-btn" data-act="group" data-g="${g.id}" aria-pressed="${on}" title="${on ? 'Click again to show everyone' : `Show on the map where ${g.noun} miss a service`}">${inner}</button>`;
  }).join('');
}
// IF-City Fig. B1 style: rows × applied services, cell = share within target,
// green/red vs the column's city value; right margin = row "all", bottom = city.
function smxMatrix(rows) {
  const cats = smxApplied(); if (!cats.length) return '<p class="smx-note">Tick at least one service.</p>';
  const all = smxIdsFor(null), m = smxState.mode;
  const city = cats.map(c => smxShare(all, m, undefined, [c])), cityAll = smxShare(all, m);
  const maxPop = Math.max(...rows.map(r => r.pop), 1);
  const head = `<tr><th></th><th class="smx-size">residents</th>${cats.map(c => `<th title="${SMX_CAT_LABEL[c]}"><span class="smx-sw" style="background:${smxRgb(SMX_CAT_COLOR[c])}"></span>${SMX_CAT_LABEL[c].split(' ')[0]}</th>`).join('')}<th>all</th></tr>`;
  const body = rows.map(r => {
    const vals = cats.map(c => smxShare(r.ids, m, r.w, [c])), va = smxShare(r.ids, m, r.w);
    return `<tr><td class="smx-rl">${r.label}</td><td class="smx-size"><span style="width:${r.pop / maxPop * 100}%"></span></td>${vals.map((v, i) => `<td style="background:${smxCellColor(v, city[i])}">${smxPct(v)}</td>`).join('')}<td class="smx-all" style="background:${smxCellColor(va, cityAll)}">${smxPct(va)}</td></tr>`;
  }).join('');
  const foot = `<tr class="smx-city"><td class="smx-rl">City</td><td></td>${city.map(v => `<td>${smxPct(v)}</td>`).join('')}<td class="smx-all">${smxPct(cityAll)}</td></tr>`;
  return `<div class="smx-mx"><table>${head}${body}${foot}</table></div>`;
}
function smxIncomeRows() {
  const feats = baseCityFC.features, ids = smxIdsFor(null).filter(fi => Number.isFinite(feats[fi].properties.__synthIncome))
    .sort((a, b) => feats[a].properties.__synthIncome - feats[b].properties.__synthIncome);
  const tot = ids.reduce((s, fi) => s + feats[fi].properties.__synthPop, 0), rows = [[], [], [], [], []]; let acc = 0;
  for (const fi of ids) { const w = feats[fi].properties.__synthPop; rows[Math.min(4, Math.floor(5 * (acc + w / 2) / tot))].push(fi); acc += w; }
  const lab = ['Poorest fifth', '2nd fifth', 'Middle fifth', '4th fifth', 'Richest fifth'];
  return rows.map((r, k) => ({ label: lab[k], ids: r, pop: r.reduce((s, fi) => s + feats[fi].properties.__synthPop, 0) }));
}
function smxBarrierBar(ids) {
  const { phi, total } = smxShapley(ids, smxState.mode);
  const ent = Object.entries(phi).filter(([, v]) => v > 0.0005).sort((a, b) => b[1] - a[1]);
  if (!(total > 0)) return `<div class="smx-note">Everyone reaches all selected services.</div>`;
  return `<div class="smx-bar" title="Share of residents who miss at least one service, split fairly between the services">${ent.map(([c, v]) => `<span style="width:${v / total * 100}%;background:${smxRgb(SMX_CAT_COLOR[c])}" title="${SMX_CAT_LABEL[c]}: ${smxPct(v)} of residents"></span>`).join('')}</div>
    <div class="smx-note">${smxPct(total)} miss at least one · main barrier: <b>${SMX_CAT_LABEL[ent[0][0]]}</b> (${smxPct(ent[0][1])})${ent[1] ? `, then ${SMX_CAT_LABEL[ent[1][0]]} (${smxPct(ent[1][1])})` : ''}</div>`;
}
function smxBuildupChart(series) {
  const sel = smxSelectedInOrder(), n = sel.length; if (!n) return '';
  const W = 330, H = 150, L = 30, R = 8, T = 8, B = 46, x = k => L + (W - L - R) * k / n, y = v => T + (H - T - B) * (1 - v);
  let s = `<svg viewBox="0 0 ${W} ${H}" class="smx-chart">`;
  [0, 0.5, 1].forEach(v => { s += `<line x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}" class="smx-grid"/><text x="${L - 4}" y="${y(v) + 3}" text-anchor="end">${v * 100}%</text>`; });
  sel.forEach((c, k) => { s += `<text x="${x(k + 1)}" y="${H - B + 10}" text-anchor="end" transform="rotate(-38 ${x(k + 1)} ${H - B + 10})">+${SMX_CAT_LABEL[c]}</text>`; });
  if (smxState.step != null) s += `<line x1="${x(smxState.step)}" x2="${x(smxState.step)}" y1="${T}" y2="${H - B}" class="smx-now"/>`;
  for (const se of series) {
    const vals = [1, ...sel.map((c, k) => smxShare(se.ids, smxState.mode, undefined, sel.slice(0, k + 1)))];
    s += `<polyline points="${vals.map((v, k) => `${x(k)},${y(v)}`).join(' ')}" fill="none" stroke="${se.color}" stroke-width="${se.w || 2}" ${se.dash ? 'stroke-dasharray="4 3"' : ''}/>`;
  }
  return s + '</svg>';
}
// Where the selected group's residents who miss >= 1 service live: districts ranked
// by number of people (absolute), bar = people, right = share of that group in the district.
function smxAffectedList() {
  const g = smxGroup(); if (!g) return '<p class="smx-note">Click a group to see on the map where its residents miss a service.</p>';
  const { rows, total } = smxAffectedDistricts(g);
  if (!rows.length) return `<p class="smx-note">All ${g.noun} reach every selected service.</p>`;
  let acc = 0, half = 0; for (const r of rows) { acc += r.missing; half++; if (acc >= total / 2) break; }
  const top = rows.slice(0, 10), max = top[0].missing, rnd = v => Math.round(v).toLocaleString('en');
  return `<p class="smx-note"><b>${rnd(total)}</b> ${g.noun} miss at least one service. Half of them live in <b>${half}</b> of ${smxData.byDeso.size} districts. Click a district to pin it.</p>
    <div class="smx-aff"><div class="smx-affh"><span>District</span><span>People missing a service</span><span></span><span>of its ${g.noun}</span></div>${top.map(r => `<button data-act="pin" data-d="${r.d}" title="${smxDesoName(r.d)}: ${rnd(r.missing)} of ${rnd(r.group)} ${g.noun} miss a service"><span class="smx-rl">${smxDesoName(r.d)}</span>
      <span class="smx-track"><span class="smx-fill" style="width:${r.missing / max * 100}%;background:#d64830"></span></span><b>${rnd(r.missing)}</b><span class="smx-t">${smxPct(r.share)}</span></button>`).join('')}</div>`;
}
const SMX_PIN_COLORS = ['#7b3fa0', '#c08a00', '#0f7f8f', '#c2410c'];

function smxRender() {
  const el = smxPanelEl(); if (!smxData) return;
  const all = smxIdsFor(null), applied = smxApplied(), sel = smxSelectedInOrder(), m = smxState.mode;
  const share = smxShare(all, m);
  const svc = smxState.order.map(c => {
    const on = smxState.selected.has(c), k = sel.indexOf(c), app = applied.includes(c);
    return `<div class="smx-svc ${app ? 'on' : ''}"><input type="checkbox" id="smx_${c}" data-cat="${c}" ${on ? 'checked' : ''}><span class="smx-sw" style="background:${smxRgb(SMX_CAT_COLOR[c])}"></span>
      <label for="smx_${c}">${on ? `${k + 1}. ` : ''}${SMX_CAT_LABEL[c]} <span class="smx-t">${serviceTargetFor(c)} min</span></label>
      <button data-act="up" data-c="${c}" aria-label="Move ${SMX_CAT_LABEL[c]} up">▲</button><button data-act="down" data-c="${c}" aria-label="Move ${SMX_CAT_LABEL[c]} down">▼</button></div>`;
  }).join('');
  const modes = SMX_MODES.map(md => { const v = smxShare(all, md); return `<button data-act="mode" data-v="${md}" aria-pressed="${md === m}"><span>${SMX_MODE_LABEL[md]}</span><b>${smxPct(v)}</b></button>`; }).join('');
  const pinRows = smxState.pins.map(d => { const ids = smxIdsFor(d); return { label: smxDesoName(d), ids, pop: ids.reduce((s, fi) => s + baseCityFC.features[fi].properties.__synthPop, 0) }; });
  const pins = smxState.pins.length ? smxState.pins.map((d, k) => `<div class="smx-pin"><div class="smx-pinh"><span class="smx-dot" style="background:${SMX_PIN_COLORS[k]}"></span><b>${smxDesoName(d)}</b><span class="smx-t">${pinRows[k].pop.toLocaleString('en')} residents</span><button data-act="unpin" data-d="${d}" aria-label="Unpin">×</button></div>
      <div class="smx-modes small">${SMX_MODES.map(md => `<span title="${SMX_MODE_LABEL[md]}">${SMX_MODE_LABEL[md]} <b>${smxPct(smxShare(pinRows[k].ids, md))}</b></span>`).join('')}</div>
      ${smxBarrierBar(pinRows[k].ids)}${smxGroupBars(pinRows[k].ids)}</div>`).join('')
    : '<p class="smx-note">Click homes on the map to pin up to 4 districts. The rest of the city greys out and lies flat.</p>';
  el.innerHTML = `
    <div class="smx-head"><h2>Services &amp; travel modes</h2><button class="smx-x" data-act="close" aria-label="Close">×</button></div>
    <div class="smx-big"><b>${smxPct(share)}</b> of residents reach all ${applied.length} selected services by ${SMX_MODE_LABEL[m].toLowerCase()}${smxState.step != null ? ` <span class="smx-t">(build-up step ${smxState.step} of ${sel.length})</span>` : ''}</div>
    <section><h3>Travel mode</h3><div class="smx-modes">${modes}</div></section>
    <section><h3>Services (build order)</h3>${svc}
      <div class="smx-row"><button class="smx-btn primary" data-act="play">${smxPlayTimer ? 'Stop' : '▶ Play: add one at a time'}</button></div>
      <div class="smx-seg" role="group" aria-label="Map colour"><button data-act="color" data-v="missed" aria-pressed="${smxState.colorBy === 'missed'}">Services missed</button><button data-act="color" data-v="barrier" aria-pressed="${smxState.colorBy === 'barrier'}">Main barrier</button></div></section>
    <section><h3>Who reaches all selected services</h3>${smxGroupBars(all, true)}
      <p class="smx-note">Map unit follows <b>Scale</b> (left bar): ${{ building: 'buildings — raised homes = these people miss a service there (per-home group shares are a synthetic spread of the district value)', hex: 'hexagons — colour = number of these people who miss a service', district: 'districts — colour = number of these people who miss a service' }[smxScaleLevel()]}.</p>
      <h3 style="margin-top:10px">${smxGroup() ? `Where ${smxGroup().noun} miss a service` : 'Which areas are affected'}</h3>${smxAffectedList()}</section>
    <section><h3>Main barrier in the whole city</h3>${smxBarrierBar(all)}</section>
    <section><h3>${smxState.pins.length ? 'Pinned districts × services' : 'Income fifths × services'}</h3>
      <p class="smx-note">Share of residents within target by ${SMX_MODE_LABEL[m].toLowerCase()}. Green = better than the city, red = worse.</p>
      ${smxMatrix(smxState.pins.length ? pinRows : smxIncomeRows())}</section>
    <section><h3>Compare pinned districts</h3>${pins}</section>
    <section><h3>Build-up: reaching all as services are added</h3>
      ${smxBuildupChart([{ ids: all, color: 'currentColor', dash: true, w: 1.6 }, ...smxState.pins.map((d, k) => ({ ids: smxIdsFor(d), color: SMX_PIN_COLORS[k], w: 2.4 }))])}
      <p class="smx-note">Dashed = whole city${smxState.pins.length ? '; coloured = pinned districts' : ''}.</p></section>
    <section><h3>Edit log</h3><div class="smx-log"><table><tr><th>#</th><th>Change</th><th>Mode</th><th>Services</th><th>Reach all</th></tr>
      ${smxLog.slice().reverse().map((r, i) => `<tr><td>${smxLog.length - i}</td><td>${r.label}</td><td>${r.mode}</td><td>${r.n}</td><td><b>${smxPct(r.v)}</b></td></tr>`).join('')}</table></div></section>`;
  if (typeof refreshLegend === 'function') refreshLegend();
}
