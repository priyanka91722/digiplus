const COLORS = {
  A: '#10b981',
  D: '#ef4444',
  S: '#f59e0b',
  P: '#06b6d4',
  M: '#475569',
  X: '#1e293b'
};

const STATUS_NAMES = {
  A: 'Available',
  D: 'Down (avail_sec=0)',
  S: 'Sleeping (Day 2 zero traffic)',
  P: 'Partial availability',
  M: 'Missing row',
  X: 'Decommissioned'
};

const state = {
  summary: null,
  cells: [],
  filteredCells: [],
  incidents: [],
  maintenance: [],
  suspects: [],
  feedStartMs: Date.parse('2026-12-07T00:00:00Z')
};

async function fetchJson(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
  return res.json();
}

function formatTs(intervalIdx) {
  const d = new Date(state.feedStartMs + intervalIdx * 300 * 1000);
  return d.toISOString().slice(0, 16).replace('T', ' ') + 'Z';
}

function renderSummary(s) {
  state.summary = s;
  state.feedStartMs = Date.parse(s.feed_start_utc);
  document.getElementById('handover-badge').textContent = `REF: ${s.handover_ref}`;
  document.getElementById('change-badge').textContent =
    `Rule: ${s.min_consecutive_down}+ down${s.late_feed_applied ? ' · kpi_late merged' : ''}`;
  document.getElementById('perf-badge').textContent =
    `${s.workers} workers · ${s.elapsed_ms} ms (${Number(s.rows_per_sec).toLocaleString()} rows/s)`;

  document.getElementById('kpi-clean').textContent = Number(s.clean_readings).toLocaleString();
  document.getElementById('kpi-dups').textContent = `${Number(s.duplicates_dropped).toLocaleString()} duplicates dropped`;
  document.getElementById('kpi-traffic').textContent = `${s.total_traffic_gb.toFixed(2)} GB`;
  document.getElementById('kpi-unplanned').textContent = s.unplanned_incidents;
  document.getElementById('kpi-planned').textContent =
    `${s.planned_incidents} planned / ${s.total_incidents} total`;
  document.getElementById('kpi-prb').textContent = `${s.mean_prb_pct.toFixed(2)}%`;
  document.getElementById('kpi-prb-count').textContent =
    `${Number(s.valid_prb_count).toLocaleString()} valid readings`;
  document.getElementById('kpi-sleeping').textContent = s.sleeping_cell_count;
  document.getElementById('kpi-sleeping-list').textContent =
    s.sleeping_cells.join(', ') || 'None';
  document.getElementById('inc-rule-desc').textContent =
    `${s.min_consecutive_down}+ consecutive down intervals, overlapping site outages merged.`;

  renderVendors(s.vendor_stats || []);
}

function renderVendors(vendors) {
  const wrap = document.getElementById('vendor-cards');
  wrap.innerHTML = '';
  for (const v of vendors) {
    const card = document.createElement('div');
    card.className = 'vendor-card';
    card.innerHTML = `
      <div class="vendor-name">
        <span>${v.vendor}</span>
        ${v.ratio_normalized ? '<span class="vendor-tag">0..1 &rarr; %</span>' : ''}
      </div>
      <div class="vendor-stat">${v.cell_count} cells</div>
      <div class="vendor-stat">${v.traffic_gb.toFixed(2)} GB</div>
      <div class="vendor-stat">Mean PRB: ${v.mean_prb_pct.toFixed(2)}%</div>
    `;
    wrap.appendChild(card);
  }
}

function renderClusters() {
  const wrap = document.getElementById('cluster-chips');
  wrap.innerHTML = '';
  const clusters = [...new Set(state.cells.map(c => c.cluster))].sort();
  const activeCluster = document.getElementById('cluster-filter').value;

  for (const cl of clusters) {
    const cellCount = state.cells.filter(c => c.cluster === cl).length;
    const incCount = state.incidents.filter(i => i.cluster === cl && !i.planned).length;
    const sleepCount = state.suspects.filter(s => s.cluster === cl).length;

    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = `cluster-chip ${activeCluster === cl ? 'active' : ''}`;
    btn.innerHTML = `
      <div class="cluster-chip-title">${cl} (${cellCount})</div>
      <div class="cluster-chip-meta">${incCount} unplanned · ${sleepCount} sleeping</div>
    `;
    btn.addEventListener('click', () => {
      const sel = document.getElementById('cluster-filter');
      sel.value = sel.value === cl ? 'ALL' : cl;
      applyGridFilters();
    });
    wrap.appendChild(btn);
  }
}

function populateClusters(cells) {
  const clusters = [...new Set(cells.map(c => c.cluster))].sort();
  const sel = document.getElementById('cluster-filter');
  for (const cl of clusters) {
    const opt = document.createElement('option');
    opt.value = cl;
    opt.textContent = cl;
    sel.appendChild(opt);
  }
}

function applyGridFilters() {
  const q = document.getElementById('cell-search').value.trim().toUpperCase();
  const cl = document.getElementById('cluster-filter').value;
  const vendor = document.getElementById('vendor-filter').value;
  const anom = document.getElementById('anomaly-filter').value;

  state.filteredCells = state.cells.filter(c => {
    if (q && !c.cell_id.includes(q) && !c.site_id.includes(q)) return false;
    if (cl !== 'ALL' && c.cluster !== cl) return false;
    if (vendor !== 'ALL' && c.vendor !== vendor) return false;
    if (anom === 'ANOMALY' && !/[DSX]/.test(c.timeline)) return false;
    return true;
  });

  document.getElementById('grid-count-badge').textContent =
    `Showing ${state.filteredCells.length} / ${state.cells.length} cells`;
  renderClusters();
  drawGrid();
}

function drawGrid() {
  const canvas = document.getElementById('grid-canvas');
  const cells = state.filteredCells;
  const cols = state.summary ? state.summary.total_intervals : 576;
  const rowH = Math.max(2, Math.min(12, Math.floor(540 / Math.max(1, cells.length))));
  const cellW = 2;

  canvas.width = cols * cellW;
  canvas.height = Math.max(40, cells.length * rowH);
  canvas.style.height = `${Math.min(560, Math.max(120, cells.length * Math.max(1.1, rowH)))}px`;

  const ctx = canvas.getContext('2d');
  ctx.fillStyle = '#070b14';
  ctx.fillRect(0, 0, canvas.width, canvas.height);

  for (let r = 0; r < cells.length; r++) {
    const tl = cells[r].timeline;
    const y = r * rowH;
    for (let t = 0; t < tl.length; t++) {
      const ch = tl[t];
      ctx.fillStyle = COLORS[ch] || COLORS.M;
      ctx.fillRect(t * cellW, y, cellW, rowH);
    }
  }

  const day2X = (state.summary ? state.summary.day2_start_interval : 288) * cellW;
  ctx.fillStyle = 'rgba(255, 255, 255, 0.75)';
  ctx.fillRect(day2X, 0, 2, canvas.height);
}

function setupGridInteraction() {
  const canvas = document.getElementById('grid-canvas');
  const tip = document.getElementById('grid-tooltip');

  function locate(evt) {
    const rect = canvas.getBoundingClientRect();
    const xRatio = (evt.clientX - rect.left) / rect.width;
    const yRatio = (evt.clientY - rect.top) / rect.height;
    const cols = state.summary ? state.summary.total_intervals : 576;
    const t = Math.max(0, Math.min(cols - 1, Math.floor(xRatio * cols)));
    const r = Math.max(0, Math.min(state.filteredCells.length - 1, Math.floor(yRatio * state.filteredCells.length)));
    return { t, cell: state.filteredCells[r] };
  }

  canvas.addEventListener('mousemove', evt => {
    if (!state.filteredCells.length) return;
    const { t, cell } = locate(evt);
    const ch = cell.timeline[t];
    tip.textContent = `${cell.cell_id} (${cell.vendor}, ${cell.cluster}) · #${t} ${formatTs(t)} · ${STATUS_NAMES[ch] || ch}`;
    tip.style.left = `${evt.clientX + 12}px`;
    tip.style.top = `${evt.clientY + 12}px`;
    tip.classList.remove('hidden');
  });

  canvas.addEventListener('mouseleave', () => tip.classList.add('hidden'));

  canvas.addEventListener('click', async evt => {
    if (!state.filteredCells.length) return;
    const { cell } = locate(evt);
    await inspectCell(cell.cell_id);
  });
}

async function inspectCell(cellId) {
  const data = await fetchJson(`/api/cell?id=${encodeURIComponent(cellId)}`);
  const box = document.getElementById('cell-inspector');
  document.getElementById('inspector-title').textContent =
    `${data.cell_id} (${data.site_id}, ${data.cluster}, ${data.vendor}, ${data.band_mhz} MHz) — Day 1 (blue) vs Day 2 (amber) 5-min MB`;
  box.classList.remove('hidden');

  const canvas = document.getElementById('inspector-chart');
  const ctx = canvas.getContext('2d');
  const w = canvas.width;
  const h = canvas.height;
  ctx.clearRect(0, 0, w, h);
  ctx.fillStyle = '#0b1120';
  ctx.fillRect(0, 0, w, h);

  const vals = [...data.day1_traffic_mb, ...data.day2_traffic_mb].filter(v => v !== null);
  const maxV = Math.max(1, ...vals);

  function drawLine(arr, color) {
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.6;
    ctx.beginPath();
    let started = false;
    for (let i = 0; i < arr.length; i++) {
      if (arr[i] === null) {
        started = false;
        continue;
      }
      const x = (i / (arr.length - 1)) * (w - 20) + 10;
      const y = h - 14 - (arr[i] / maxV) * (h - 28);
      if (!started) { ctx.moveTo(x, y); started = true; }
      else ctx.lineTo(x, y);
    }
    ctx.stroke();
  }

  drawLine(data.day1_traffic_mb, '#60a5fa');
  drawLine(data.day2_traffic_mb, '#f59e0b');
}

function renderIncidents() {
  const mode = document.getElementById('inc-filter').value;
  const tbody = document.getElementById('incidents-tbody');
  tbody.innerHTML = '';

  const rows = state.incidents.filter(inc => {
    if (mode === 'UNPLANNED') return !inc.planned;
    if (mode === 'PLANNED') return inc.planned;
    return true;
  });

  for (const inc of rows) {
    const tr = document.createElement('tr');
    tr.innerHTML = `
      <td><strong>${inc.site_id}</strong></td>
      <td>${inc.cluster}</td>
      <td>${inc.cell_ids.join(', ')}</td>
      <td>${inc.start_utc.slice(0, 16).replace('T', ' ')}Z</td>
      <td>${inc.duration_minutes} min</td>
      <td>${inc.planned
        ? `<span class="pill pill-planned">PLANNED (${inc.ticket})</span>`
        : `<span class="pill pill-unplanned">UNPLANNED</span>`}</td>
    `;
    tr.addEventListener('click', () => {
      document.getElementById('cell-search').value = inc.site_id;
      applyGridFilters();
    });
    tbody.appendChild(tr);
  }
}

function renderMaintenance() {
  const tbody = document.getElementById('maint-tbody');
  tbody.innerHTML = '';
  const plannedTickets = new Set(state.incidents.filter(i => i.planned && i.ticket).map(i => i.ticket));

  for (const w of state.maintenance) {
    const executed = plannedTickets.has(w.ticket);
    const tr = document.createElement('tr');
    tr.innerHTML = `
      <td><strong>${w.ticket}</strong></td>
      <td>${w.site_id}</td>
      <td>${w.activity}</td>
      <td>${w.start_utc.slice(5, 16).replace('T', ' ')}Z &ndash; ${w.end_utc.slice(11, 16)}Z</td>
      <td>${executed
        ? '<span class="pill pill-planned">Planned Outage</span>'
        : '<span class="pill pill-noop">No Outage</span>'}</td>
    `;
    tr.addEventListener('click', () => {
      document.getElementById('cell-search').value = w.site_id;
      applyGridFilters();
    });
    tbody.appendChild(tr);
  }
}

function renderBrief(s) {
  const ul = document.getElementById('handover-brief');
  const longest = [...state.incidents]
    .filter(i => !i.planned)
    .sort((a, b) => b.duration_minutes - a.duration_minutes)
    .slice(0, 3)
    .map(i => `${i.site_id} (${i.duration_minutes}m)`)
    .join(', ');
  const decommCount = state.cells.filter(c => c.status === 'decommissioned').length;

  ul.innerHTML = `
    <li><strong>Network Volume &amp; Load:</strong> Carried <strong>${s.total_traffic_gb.toFixed(2)} GB</strong> over 48h across 480 cells (${decommCount} decommissioned cleanly) with <strong>${s.mean_prb_pct.toFixed(2)}%</strong> mean PRB utilisation.</li>
    <li><strong>Outages (${s.min_consecutive_down}+ consecutive down rule):</strong> <strong>${s.unplanned_incidents} unplanned</strong> and <strong>${s.planned_incidents} planned</strong> site incidents. Longest unplanned outages: ${longest || 'None'}.</li>
    <li><strong>Sleeping Cells (Day 2):</strong> <strong>${s.sleeping_cell_count}</strong> suspects flagged (<strong>${s.sleeping_cells.join(', ')}</strong>) — reporting full availability during hours that carried traffic on Day 1.</li>
    <li><strong>Data Quality Notes:</strong> Dropped <strong>${Number(s.duplicates_dropped).toLocaleString()}</strong> duplicates by R1; corrected CHARLIE PRB ratio (0..1) to percentage.</li>
  `;
}

function drawHourlySparkline(canvas, d1, d2) {
  const ctx = canvas.getContext('2d');
  const w = canvas.width;
  const h = canvas.height;
  ctx.fillStyle = '#0b1120';
  ctx.fillRect(0, 0, w, h);

  const maxV = Math.max(1, ...d1, ...d2);
  function plot(arr, color) {
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    ctx.beginPath();
    for (let i = 0; i < arr.length; i++) {
      const x = (i / (arr.length - 1)) * (w - 16) + 8;
      const y = h - 10 - (arr[i] / maxV) * (h - 20);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    }
    ctx.stroke();
  }
  plot(d1, '#60a5fa');
  plot(d2, '#f59e0b');
}

function renderSleepingCells(suspects) {
  const wrap = document.getElementById('sleeping-cards');
  wrap.innerHTML = '';
  for (const s of suspects) {
    const card = document.createElement('div');
    card.className = 'suspect-card';
    card.innerHTML = `
      <div class="suspect-top">
        <span class="suspect-title">${s.cell_id} (${s.cluster}, ${s.vendor}, ${s.band_mhz} MHz)</span>
        <span class="suspect-meta">Day 1: ${s.day1_traffic_gb.toFixed(2)} GB (avg RRC ${s.day1_avg_rrc.toFixed(1)}) &rarr; Day 2: ${s.day2_traffic_gb.toFixed(2)} GB (avg RRC ${s.day2_avg_rrc.toFixed(1)})</span>
      </div>
      <div class="suspect-reason">${s.reason}</div>
      <canvas class="suspect-chart" width="520" height="86"></canvas>
    `;
    card.addEventListener('click', () => inspectCell(s.cell_id));
    wrap.appendChild(card);
    drawHourlySparkline(card.querySelector('canvas'), s.day1_hourly_mb, s.day2_hourly_mb);
  }
}

async function init() {
  const [summary, incData, gridData, sleepData] = await Promise.all([
    fetchJson('/api/summary'),
    fetchJson('/api/incidents'),
    fetchJson('/api/grid'),
    fetchJson('/api/sleeping-cells')
  ]);

  state.incidents = incData.incidents;
  state.maintenance = incData.maintenance_windows || [];
  state.cells = gridData.cells;
  state.filteredCells = gridData.cells;
  state.suspects = sleepData.suspects;

  renderSummary(summary);
  populateClusters(state.cells);
  applyGridFilters();
  setupGridInteraction();
  renderIncidents();
  renderMaintenance();
  renderSleepingCells(state.suspects);
  renderBrief(summary);

  document.getElementById('cell-search').addEventListener('input', applyGridFilters);
  document.getElementById('cluster-filter').addEventListener('change', applyGridFilters);
  document.getElementById('vendor-filter').addEventListener('change', applyGridFilters);
  document.getElementById('anomaly-filter').addEventListener('change', applyGridFilters);
  document.getElementById('inc-filter').addEventListener('change', renderIncidents);
  document.getElementById('inspector-close').addEventListener('click', () => {
    document.getElementById('cell-inspector').classList.add('hidden');
  });
}

init().catch(err => {
  console.error(err);
  alert('Failed to load NOC data: ' + err.message);
});
