// travelTimeLegend.js — legend, headline box and POI sliders for the
// "Inequality counted per: Urban resident" unit (models/fairness.js:
// TRAVEL_TIME_CLASSES, serviceTargetFor, travelTimeClassLevel).
// In that unit each home is coloured by the selected service that misses its
// TARGET travel time the most (time / target), in fixed classes. The POI sliders
// set each service's target in minutes (the user's priority).

const TRAVEL_MODE_NOUN = { walking: 'Walking', cycling: 'Cycling', driving: 'Driving', transit: 'Public transport' };

function travelTimeLegendActive() {
  return typeof fairCleanEquity !== 'undefined' && fairCleanEquity
    && typeof fairnessModel !== 'undefined' && fairnessModel === 'ifcity'
    && (typeof mapColorVar === 'undefined' || mapColorVar === 'fairness');
}

function selectedServiceCats() {
  if (typeof fairCategory === 'undefined' || !fairCategory) return [];
  if (fairCategory === 'mix' && typeof selectedPOIMix !== 'undefined') return selectedPOIMix.map(m => m.cat);
  return [fairCategory];
}

function _fmtMin(x) { return Number.isInteger(x) ? String(x) : x.toFixed(1).replace(/\.0$/, ''); }

// Legend rows: [classLevel, text]. One service: minutes (class bounds x its
// target). Several: number of services beyond their target.
function travelTimeLegendRows() {
  const cats = selectedServiceCats();
  if (cats.length === 1 && typeof serviceTargetFor === 'function') {
    const t = serviceTargetFor(cats[0]);
    const b = (typeof TRAVEL_TIME_CLASSES !== 'undefined') ? TRAVEL_TIME_CLASSES : [0.5, 1, 1.5, 2];
    const m = b.map(x => _fmtMin(x * t));
    return [
      [ACCESS_CLASS_LEVELS[0], `${m[0]} min or less`],
      [ACCESS_CLASS_LEVELS[1], `${m[0]}–${m[1]} min (within your ${t}-min target)`],
      [ACCESS_CLASS_LEVELS[2], `${m[1]}–${m[2]} min (beyond target)`],
      [ACCESS_CLASS_LEVELS[3], `${m[2]}–${m[3]} min`],
      [ACCESS_CLASS_LEVELS[4], `more than ${m[3]} min`],
    ];
  }
  const k = (typeof missedClassStep === 'function') ? missedClassStep(cats.length) : 1;
  const span = (i) => {                       // class i (1..3) covers ((i-1)k, ik]
    const lo = (i - 1) * k + 1, hi = i * k;
    const n = lo === hi ? `${lo}` : `${lo}–${hi}`;
    return `${n} service${hi === 1 ? '' : 's'} beyond target`;
  };
  return [
    [ACCESS_CLASS_LEVELS[0], 'All selected services within your target time'],
    [ACCESS_CLASS_LEVELS[1], span(1)],
    [ACCESS_CLASS_LEVELS[2], span(2)],
    [ACCESS_CLASS_LEVELS[3], span(3)],
    [ACCESS_CLASS_LEVELS[4], `${3 * k + 1} or more services beyond target`],
  ];
}

function travelTimeLegendTitle() {
  const mode = (typeof normalizeTravelMode === 'function') ? normalizeTravelMode(fairnessTravelMode) : 'walking';
  const noun = (TRAVEL_MODE_NOUN[mode] || 'Travel').toLowerCase();
  const cats = selectedServiceCats();
  const name = (c) => (typeof prettyPOIName === 'function' ? prettyPOIName(c) : c);
  if (cats.length === 1) return `${noun[0].toUpperCase() + noun.slice(1)} time to the nearest ${name(cats[0]).toLowerCase()}`;
  return `Selected services within your target ${noun} time`;
}

function travelTimeTargetsLine() {
  const cats = selectedServiceCats();
  if (cats.length < 2) return 'Change the target with the slider in POIs.';
  const name = (c) => (typeof prettyPOIName === 'function' ? prettyPOIName(c) : c);
  return `Target: ${serviceTargetFor(cats[0])}′ for every service (set in POIs).`;
}

function _setFairnessTabLabel(leg, text) {
  const tab = leg.querySelector('.legend-tab[data-colorvar="fairness"]');
  if (!tab) return;
  // Replace only the first text node so the (?) help icon stays.
  const tn = Array.from(tab.childNodes).find(n => n.nodeType === 3 && n.textContent.trim());
  if (!tn) return;
  if (tab.dataset.origLabel == null) tab.dataset.origLabel = tn.textContent;
  tn.textContent = text != null ? text : tab.dataset.origLabel;
}

// Called from updateLegendRamp (lib/supplyProvisionLens.js). Returns true when it
// took over the legend body; restores the default ramp otherwise.
function applyTravelTimeLegend(leg) {
  const ramp = leg.querySelector('.ramp');
  const lab = leg.querySelector('.ramp-labels');
  const note = leg.querySelector('#legendNote');
  const slot = leg.querySelector('#legendScaleSlot');
  if (!ramp || !lab) return false;
  let list = leg.querySelector('#legendClassList');
  if (!travelTimeLegendActive()) {
    if (list) list.remove();
    ramp.style.display = ''; lab.style.display = '';
    if (slot) slot.style.display = '';
    if (leg.dataset.travelTime === '1') { _setFairnessTabLabel(leg, null); delete leg.dataset.travelTime; }
    return false;
  }
  leg.dataset.travelTime = '1';
  _setFairnessTabLabel(leg, 'Access');
  ramp.style.display = 'none'; lab.style.display = 'none';
  if (slot) slot.style.display = 'none';
  if (!list) {
    list = document.createElement('div');
    list.id = 'legendClassList';
    list.style.cssText = 'display:flex;flex-direction:column;gap:4px;font-size:12px;color:var(--ink-2,#333);';
    ramp.insertAdjacentElement('beforebegin', list);
  }
  const sw = (bgCss) => `<span style="width:14px;height:14px;border-radius:3px;flex:none;background:${bgCss};"></span>`;
  // Filled faint grey, no border: matches the faint buildings on the map and
  // does not read as an (unchecked) checkbox like the earlier bordered box.
  const hatch = 'rgba(150,150,150,0.35)';
  const row = (swatch, text) => `<div style="display:flex;align-items:center;gap:8px;">${swatch}<span>${text}</span></div>`;
  const rows = travelTimeLegendRows().map(([lvl, text]) => {
    const [r, g, b] = colorFromScore(lvl);
    return row(sw(`rgb(${r},${g},${b})`), text);
  });
  const share = (typeof currentUncountedShare !== 'undefined' && Number.isFinite(currentUncountedShare))
    ? ` (${Math.round(currentUncountedShare * 100)}% of buildings)` : '';
  rows.push(row(sw(hatch),
    `Not counted: no residents (sheds, shops, schools…) or outside the urban area${share}`));
  list.innerHTML = `<div style="font-weight:600;margin-bottom:2px;">${travelTimeLegendTitle()}</div>` + rows.join('');
  if (note) note.textContent = travelTimeTargetsLine();
  return true;
}

// Headline box. One service: share of urban residents within target. Several:
// mean number of the selected services beyond target per urban resident.
function applyTravelTimeOverallMetric() {
  const val = document.getElementById('metricOverall');
  const box = val?.closest('.metric');
  const label = box?.querySelector('.metric-label');
  if (!val || !box || !label) return;
  if (label.dataset.orig == null) { label.dataset.orig = label.innerHTML; box.dataset.origTip = box.dataset.metricTip || ''; }
  const active = (typeof fairActive !== 'undefined' && fairActive);
  if (travelTimeLegendActive()) {
    const n = selectedServiceCats().length;
    if (n > 1) {
      label.textContent = 'Beyond target';
      box.dataset.metricTip = 'Average number of the selected services that are beyond their target travel time, per urban resident. ↓ lower is better.';
      const m = (typeof currentMissedMean !== 'undefined') ? currentMissedMean : null;
      val.textContent = (active && Number.isFinite(m)) ? `${m.toFixed(1)} of ${n}` : '—';
    } else {
      label.textContent = 'Within target';
      box.dataset.metricTip = 'Share of urban residents within the target travel time. ↑ higher is better.';
      const v = (typeof currentWithinTarget !== 'undefined') ? currentWithinTarget : null;
      val.textContent = (active && Number.isFinite(v)) ? `${Math.round(v * 100)}%` : '—';
    }
  } else if (label.textContent === 'Within target' || label.textContent === 'Beyond target') {
    label.innerHTML = label.dataset.orig;
    box.dataset.metricTip = box.dataset.origTip;
  }
}

// POI sliders: weights 1–10 per building (original unit) or TARGET minutes per
// service (Urban resident unit). Called on unit switch and popover sync.
const POI_HINT_WEIGHTS = 'Select categories and weights (1–10). Map updates live.';
const POI_HINT_TARGETS = 'Select services. One target travel time applies to every service (default 15 min); any slider changes it for all.';
function applyWeightLock() {
  const pop = document.getElementById('shellPOIPopover');
  if (!pop) return;
  const targets = typeof fairCleanEquity !== 'undefined' && fairCleanEquity;
  pop.querySelectorAll('.shell-poi-weight').forEach(rng => {
    const cat = rng.dataset.cat;
    const chk = pop.querySelector(`.shell-poi-check[data-cat="${cat}"]`);
    const num = pop.querySelector(`.shell-poi-numb[data-cat="${cat}"]`);
    rng.disabled = !(chk && chk.checked);
    if (targets) {
      rng.min = SERVICE_TARGET_SLIDER.min; rng.max = SERVICE_TARGET_SLIDER.max; rng.step = SERVICE_TARGET_SLIDER.step;
      rng.value = String(serviceTargetFor(cat));
      rng.title = 'Target travel time (minutes)';
      rng.dataset.mode = 'target';
      if (num) num.textContent = `${rng.value}′`;
    } else if (rng.dataset.mode === 'target') {
      const legacy = document.querySelector(`.poi-weight[data-cat="${cat}"]`);
      rng.min = 1; rng.max = 10; rng.step = 1;
      rng.value = legacy ? legacy.value : '5';
      rng.title = '';
      delete rng.dataset.mode;
      if (num) num.textContent = rng.value;
    }
  });
  const hint = pop.querySelector('[data-poi-hint]');
  if (hint) hint.textContent = targets ? POI_HINT_TARGETS : POI_HINT_WEIGHTS;
}

// Slider input in target mode: returns true when handled (caller skips the
// legacy weight path). Recomputes on release only ('change').
let _targetRecomputeTimer = null;
function handleTargetSlider(rng, evType) {
  if (rng.dataset.mode !== 'target') return false;
  const cat = rng.dataset.cat;
  const v = Number(rng.value);
  // One target for all services: any slider sets every service and moves the other sliders with it.
  if (Number.isFinite(v) && v > 0) Object.keys(serviceTargetMin).forEach(k => { serviceTargetMin[k] = v; });
  document.querySelectorAll('#shellPOIPopover .shell-poi-weight[data-mode="target"]').forEach(r => { if (r !== rng) r.value = rng.value; });
  document.querySelectorAll('#shellPOIPopover .shell-poi-numb').forEach(n => { if (n.textContent.endsWith('′')) n.textContent = `${rng.value}′`; });
  if (evType === 'change' && typeof recomputeFairnessAfterWhatIf === 'function') {
    clearTimeout(_targetRecomputeTimer);
    _targetRecomputeTimer = setTimeout(() => recomputeFairnessAfterWhatIf(), 50);
  }
  return true;
}
