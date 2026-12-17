// CARTOON 3D MAP (prototype, 17 Dec 2026). Top-bar tree button toggles it.
// While on: the MapLibre basemap becomes a plain cream background and deck.gl draws
//   ground   flat nature/water areas      (cities/<city>/cartoon/ground.geojson)
//   roads    white roads with a soft edge (cartoon/roads.geojson)
//   trees    low-poly instanced 3D trees  (cartoon/trees.json; conifers + round crowns)
// Look modelled on clean 3D city renders: soft muted colours, light buildings (fairness colour still fills the
// whole building), soft sun lighting. Buildings = real footprints + real laser heights; subtle windows + doors from a shader (fade out when zoomed out); no fake roofs. Data: tools/cartoon/bake_cartoon.py (OSM, ODbL).
(function () {
  const S = { on: false, city: null, data: null, loading: null };
  // No MapLibre layers: the canvas stays transparent, so the map container's CSS sky gradient shows above the
  // horizon; deck.gl draws a large land plane (cartoon-land) under everything.
  const CARTOON_STYLE = { version: 8, sources: {}, layers: [] };
  const SKY = 'linear-gradient(to bottom, #b4cfe8 0%, #dbe7f1 45%, #eeece6 100%)';
  const LAND = [241, 240, 236];
  const PLAIN_BUILDING = [240, 240, 238];   // buildings without a fairness colour

  // Very pale, low-contrast nature: FAVE's fairness ramp itself uses greens and blues, so the ground must stay
  // quiet or it competes with the buildings (17 Dec 2026: saturated greens read as noise). Farmland = land.
  const GROUND_COLORS = {
    farmland: null, grass: [218, 228, 206], wetland: [224, 231, 222], scrub: [225, 230, 216],
    park: [216, 227, 203], pitch: [216, 227, 203], forest: [226, 231, 218], water: [200, 216, 230],
  };
  const ROAD = { // width in metres, fill, edge (a darker outline makes streets readable on the pale ground)
    major: [16, [206, 208, 213], [166, 169, 176]], minor: [10, [220, 221, 225], [180, 183, 189]],
    service: [5.5, [225, 225, 228], [194, 196, 200]], path: [2.6, [204, 193, 170], null], rail: [3, [158, 154, 150], null],
  };

  // ---------- low-poly meshes (flat-shaded: one normal per face) ----------
  function meshFromTris(tris) {
    const pos = [], nrm = [];
    for (const [a, b, c] of tris) {
      const u = [b[0] - a[0], b[1] - a[1], b[2] - a[2]], v = [c[0] - a[0], c[1] - a[1], c[2] - a[2]];
      let n = [u[1] * v[2] - u[2] * v[1], u[2] * v[0] - u[0] * v[2], u[0] * v[1] - u[1] * v[0]];
      const l = Math.hypot(...n) || 1; n = n.map(x => x / l);
      pos.push(...a, ...b, ...c); nrm.push(...n, ...n, ...n);
    }
    const n = pos.length / 3;
    return { attributes: {
      POSITION: { value: new Float32Array(pos), size: 3 }, NORMAL: { value: new Float32Array(nrm), size: 3 },
      TEXCOORD_0: { value: new Float32Array(n * 2), size: 2 } } };
  }
  function ring(r, z, k, rot = 0) { return Array.from({ length: k }, (_, i) => { const a = rot + i / k * Math.PI * 2; return [Math.cos(a) * r, Math.sin(a) * r, z]; }); }
  function frustum(r0, z0, r1, z1, k) { // side wall (+ top cap if r1 > 0)
    const A = ring(r0, z0, k), B = ring(r1, z1, k), t = [];
    for (let i = 0; i < k; i++) { const j = (i + 1) % k; t.push([A[i], A[j], B[j]]); if (r1 > 0) t.push([A[i], B[j], B[i]]); }
    return t;
  }
  // unit trees: x,y scaled by crown radius, z by height (instance getScale = [r, r, h])
    const TRUNK = meshFromTris(frustum(0.13, 0, 0.09, 0.5, 6));
  const CONIFER = meshFromTris([...frustum(1.0, 0.22, 0.55, 0.55, 7), ...frustum(0.72, 0.5, 0, 1.0, 7)]);
  const ROUND = (() => { // low-poly blob: stacked frustums
    const z = [0.34, 0.45, 0.66, 0.88, 1.0], r = [0.0, 0.85, 1.0, 0.7, 0.0], t = [];
    for (let i = 0; i < 4; i++) {
      const A = ring(r[i], z[i], 8, i * 0.2), B = ring(r[i + 1], z[i + 1], 8, (i + 1) * 0.2);
      for (let a = 0; a < 8; a++) { const b = (a + 1) % 8; t.push([A[a], A[b], B[b]]); t.push([A[a], B[b], B[a]]); }
    }
    return meshFromTris(t);
  })();
  // ---------- soft lighting (sun from the south-east + cool fill light) ----------
  const LIGHTS = new deck.LightingEffect({
    ambient: new deck.AmbientLight({ color: [255, 255, 255], intensity: 1.0 }),
    sun: new deck.DirectionalLight({ color: [255, 248, 236], intensity: 1.0, direction: [-2, 4, -6] }),
    fill: new deck.DirectionalLight({ color: [214, 226, 255], intensity: 0.25, direction: [3, -2, -2] }),
  });
  const BUILDING_MAT = { ambient: 0.58, diffuse: 0.5, shininess: 12, specularColor: [24, 24, 24] };

  // ---------- subtle windows + doors on the walls (shader; multiplies the lit colour, so fairness colour stays) ----------
  // 3 m floors, 2.8 m bays; a door on the ground floor every 6th bay. Fades out when a bay is under ~6 px on screen,
  // so zoomed out the walls stay plain instead of noisy.
  class WindowsExtension extends deck.LayerExtension {
    getShaders() {
      return { inject: {
        'vs:#decl': 'varying vec3 cw_pos; varying vec3 cw_nrm; varying float cw_ppm;',
        'vs:DECKGL_FILTER_COLOR': 'cw_pos = geometry.position.xyz / project_uCommonUnitsPerMeter; cw_nrm = geometry.normal; cw_ppm = project_uCommonUnitsPerMeter.z * project_uScale;',
        'fs:#decl': 'varying vec3 cw_pos; varying vec3 cw_nrm; varying float cw_ppm;',
        'fs:DECKGL_FILTER_COLOR': `
          if (!bool(picking_uActive)) {
            vec3 n = normalize(cw_nrm);
            float fade = smoothstep(2.0, 4.5, cw_ppm);
            if (fade > 0.0 && abs(n.z) < 0.5 && cw_pos.z > 0.3) {
              vec2 t = normalize(vec2(-n.y, n.x));
              float u = dot(cw_pos.xy, t);
              float bay = floor(u / 2.8), fx = fract(u / 2.8), fy = fract(cw_pos.z / 3.0);
              bool ground = cw_pos.z < 3.0;
              bool isDoor = ground && mod(bay, 6.0) == 2.0;
              float win = step(0.30, fx) * step(fx, 0.70) * step(0.38, fy) * step(fy, 0.78);
              float door = isDoor ? step(0.32, fx) * step(fx, 0.68) * step(cw_pos.z, 2.2) : 0.0;
              if (isDoor) win = 0.0;
              float frame = (step(0.27, fx) * step(fx, 0.73) * step(0.35, fy) * step(fy, 0.81)) - win;
              color.rgb = mix(color.rgb, color.rgb * vec3(0.66, 0.72, 0.82), win * 0.85 * fade);
              color.rgb = mix(color.rgb, min(color.rgb * 1.12, vec3(1.0)), max(frame, 0.0) * 0.6 * fade);
              color.rgb = mix(color.rgb, color.rgb * vec3(0.52, 0.46, 0.42), door * fade);
            }
          }`,
      } };
    }
  }
  WindowsExtension.extensionName = 'WindowsExtension';
  const EXT_ON = [new WindowsExtension()], EXT_OFF = [];   // stable arrays: a new array rebuilds the shaders

  // ---------- data ----------
  async function ensureData() {
    const key = document.getElementById('citySelect')?.value || 'vaxjo';
    if (S.city === key && (S.data || S.loading)) return S.loading;
    S.city = key; S.data = null;
    const base = `assets/data/cities/${key}/cartoon/`;
    S.loading = Promise.all(['ground.geojson', 'roads.geojson', 'trees.json'].map(f => fetch(base + f).then(r => r.ok ? r.json() : null).catch(() => null)))
      .then(([ground, roads, trees]) => {
        S.data = { ground, roads, trees: trees ? trees.t : [], groundShown: ground ? ground.features.filter(f => GROUND_COLORS[f.properties.k]) : [] };
        if (!ground && !roads && !(trees && trees.t.length)) console.warn('[FAVE] cartoon map: no baked data for', key, '(tools/cartoon/bake_cartoon.py)');
        if (typeof updateLayers === 'function') updateLayers();
      });
    return S.loading;
  }


  // ---------- layers ----------
  function layersBelow() {   // drawn before the buildings
    if (!S.on) return [];
    ensureData();
    const d = S.data; if (!d) return [];
    const L = [];
    const flat = { pickable: false, material: false, parameters: { depthTest: false } };
    const v = typeof map !== 'undefined' && map ? map.getCenter() : { lng: 14.8, lat: 56.88 };
    L.push(new deck.PolygonLayer({ id: 'cartoon-land', data: [[[v.lng - 1.5, v.lat - 1], [v.lng + 1.5, v.lat - 1], [v.lng + 1.5, v.lat + 1], [v.lng - 1.5, v.lat + 1]]],
      ...flat, getPolygon: d => d, getFillColor: LAND, stroked: false }));
    if (d.ground) L.push(new deck.GeoJsonLayer({ id: 'cartoon-ground', data: d.groundShown, ...flat, stroked: false, filled: true,
      getFillColor: f => GROUND_COLORS[f.properties.k] || [200, 210, 170] }));
    if (d.roads) {
      if (!d.roadsBy) { d.roadsBy = {}; for (const f of d.roads.features) (d.roadsBy[f.properties.k] ||= []).push(f); }
      const pathsOf = k => d.roadsBy[k] || [];
      for (const k of ['path', 'rail', 'service', 'minor', 'major']) {
        const [w, col, edge] = ROAD[k], data = pathsOf(k); if (!data.length) continue;
        if (edge) L.push(new deck.GeoJsonLayer({ id: 'cartoon-road-edge-' + k, data, ...flat, stroked: true, filled: false,
          getLineColor: edge, getLineWidth: w + 2.5, lineWidthUnits: 'meters', lineWidthMinPixels: (k === 'service' ? 0.6 : 1.6), lineCapRounded: true, lineJointRounded: true }));
        L.push(new deck.GeoJsonLayer({ id: 'cartoon-road-' + k, data, ...flat, stroked: true, filled: false,
          getLineColor: col, getLineWidth: w, lineWidthUnits: 'meters', lineWidthMinPixels: (k === 'major' || k === 'minor' ? 0.8 : 0.5), lineCapRounded: true, lineJointRounded: true }));
      }
    }
    return L;
  }
  function layersAbove() {   // drawn after the buildings
    if (!S.on || !S.data) return [];
    const L = [];
    let trees = [];
    const z = typeof map !== 'undefined' && map ? map.getZoom() : 0;
    if (z >= 11.5) {   // the same (sparse) trees at every zoom; only those in and just around the view
      const b = map.getBounds(), dx = (b.getEast() - b.getWest()) * 0.2, dy = (b.getNorth() - b.getSouth()) * 0.3;
      const w = b.getWest() - dx, e = b.getEast() + dx, s0 = b.getSouth() - dy, n = b.getNorth() + dy;
      trees = (S.data.trees || []).filter(t => t[0] > w && t[0] < e && t[1] > s0 && t[1] < n);
    }
    const mat = { ambient: 0.6, diffuse: 0.5, shininess: 4, specularColor: [10, 10, 10] };
    if (trees.length) {
      const hs = Math.max(1, typeof heightScale !== 'undefined' ? heightScale : 1);   // same vertical scale as the buildings
      const common = { pickable: false, material: mat, getPosition: t => [t[0], t[1], 0], getScale: t => [t[3] * hs * 0.55, t[3] * hs * 0.55, t[2] * hs],
        updateTriggers: { getScale: [hs] } };
      L.push(new deck.SimpleMeshLayer({ id: 'cartoon-trunks', ...common, data: trees, mesh: TRUNK, getColor: [128, 112, 96] }));
      L.push(new deck.SimpleMeshLayer({ id: 'cartoon-conifers', ...common, data: trees.filter(t => t[4] === 0), mesh: CONIFER,
        getColor: t => [132 + (t[2] * 7 % 12), 154 + (t[3] * 11 % 14), 132] }));
      L.push(new deck.SimpleMeshLayer({ id: 'cartoon-crowns', ...common, data: trees.filter(t => t[4] === 1), mesh: ROUND,
        getColor: t => [148 + (t[2] * 7 % 14), 170 + (t[3] * 13 % 14), 140] }));
    }
    return L;
  }

  function toggle() {
    S.on = !S.on;
    if (S.on) ensureData();
    const box = document.getElementById('mapContainer');
    if (box) box.style.background = S.on ? SKY : '';
    try { overlay?.setProps({ effects: S.on ? [LIGHTS] : [] }); } catch (e) { console.warn('[FAVE] cartoon lighting', e); }
    if (typeof map !== 'undefined' && map) {
      const dark = document.body.getAttribute('data-theme') === 'dark';
      map.setStyle(S.on ? CARTOON_STYLE : (dark ? DARK_BASEMAP_STYLE : LIGHT_BASEMAP_STYLE));
      if (S.on) map.easeTo({ pitch: Math.max(map.getPitch(), 50), duration: 600 });
      if (!S.moveHooked) {   // trees are drawn for the current view only: refresh after a pan as well
        S.moveHooked = true;
        map.on('moveend', () => { if (S.on && typeof updateLayers === 'function') updateLayers(); });
      }
    }
    if (typeof updateLayers === 'function') updateLayers();
    return S.on;
  }

  window.faveCartoon = {
    toggle, layersBelow, layersAbove,
    isOn: () => S.on,
    buildingMaterial: () => (S.on ? BUILDING_MAT : null),
    buildingExtensions: () => (S.on ? EXT_ON : EXT_OFF),
    plainBuildingColor: () => (S.on ? PLAIN_BUILDING : null),
    resetCity: () => { S.city = null; S.data = null; },
  };
})();
