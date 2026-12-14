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
  hoverCellIdx: -1,
  hoverColIdx: -1,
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

  const incFilter = document.getElementById('inc-filter');
  incFilter.options[0].textContent = `All Incidents (${s.total_incidents})`;
  incFilter.options[1].textContent = `Unplanned Only (${s.unplanned_incidents})`;
  incFilter.options[2].textContent = `Planned Only (${s.planned_incidents})`;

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
      <div class="vendor-stat">Cells: <strong>${v.cell_count}</strong></div>
      <div class="vendor-stat">Traffic: <strong>${v.traffic_gb.toFixed(2)} GB</strong></div>
      <div class="vendor-stat">Mean PRB: <strong>${v.mean_prb_pct.toFixed(2)}%</strong></div>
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

function syncQuickPills(mode) {
  document.querySelectorAll('.qpill[data-mode]').forEach(btn => {
    btn.classList.toggle('active', btn.dataset.mode === mode);
  });
}

function applyGridFilters() {
  const q = document.getElementById('cell-search').value.trim().toUpperCase();
  const cl = document.getElementById('cluster-filter').value;
  const vendor = document.getElementById('vendor-filter').value;
  const anom = document.getElementById('anomaly-filter').value;
  const sleepingIds = new Set(state.suspects.map(s => s.cell_id));

  state.filteredCells = state.cells.filter(c => {
    if (q && !c.cell_id.includes(q) && !c.site_id.includes(q)) return false;
    if (cl !== 'ALL' && c.cluster !== cl) return false;
    if (vendor !== 'ALL' && c.vendor !== vendor) return false;
    if (anom === 'ANOMALY' && !/[DSX]/.test(c.timeline)) return false;
    if (anom === 'SLEEPING' && !sleepingIds.has(c.cell_id)) return false;
    return true;
  });

  document.getElementById('grid-count-badge').textContent =
    `${state.filteredCells.length} / ${state.cells.length} cells`;
  syncQuickPills(anom);
  renderClusters();
  drawGrid();
}

function drawGrid() {
  const canvas = document.getElementById('grid-canvas');
  const cells = state.filteredCells;
  const cols = state.summary ? state.summary.total_intervals : 576;
  const rowH = Math.max(2, Math.min(18, Math.floor(540 / Math.max(1, cells.length))));
  const cellW = 2;

  canvas.width = cols * cellW;
  canvas.height = Math.max(48, cells.length * rowH);
  canvas.style.height = `${Math.min(540, Math.max(120, cells.length * Math.max(1.15, rowH)))}px`;

  const ctx = canvas.getContext('2d');
  ctx.fillStyle = '#060911';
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

  // Hover row & column crosshair
  if (state.hoverCellIdx >= 0 && state.hoverCellIdx < cells.length) {
    ctx.fillStyle = 'rgba(255, 255, 255, 0.16)';
    ctx.fillRect(0, state.hoverCellIdx * rowH, canvas.width, rowH);
  }
  if (state.hoverColIdx >= 0 && state.hoverColIdx < cols) {
    ctx.fillStyle = 'rgba(255, 255, 255, 0.25)';
    ctx.fillRect(state.hoverColIdx * cellW, 0, 1, canvas.height);
  }

  // Day 2 boundary marker (interval 288)
  const day2X = (state.summary ? state.summary.day2_start_interval : 288) * cellW;
  ctx.fillStyle = 'rgba(255, 255, 255, 0.8)';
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
    return { t, r, cell: state.filteredCells[r] };
  }

  canvas.addEventListener('mousemove', evt => {
    if (!state.filteredCells.length) return;
    const { t, r, cell } = locate(evt);
    if (state.hoverCellIdx !== r || state.hoverColIdx !== t) {
      state.hoverCellIdx = r;
      state.hoverColIdx = t;
      drawGrid();
    }
    const ch = cell.timeline[t];
    tip.textContent = `${cell.cell_id} (${cell.vendor}, ${cell.cluster}) · #${t} ${formatTs(t)} · ${STATUS_NAMES[ch] || ch}`;
    tip.style.left = `${evt.clientX + 14}px`;
    tip.style.top = `${evt.clientY + 14}px`;
    tip.classList.remove('hidden');
  });

  canvas.addEventListener('mouseleave', () => {
    state.hoverCellIdx = -1;
    state.hoverColIdx = -1;
    drawGrid();
    tip.classList.add('hidden');
  });

  canvas.addEventListener('click', async evt => {
    if (!state.filteredCells.length) return;
    const { cell } = locate(evt);
    await inspectCell(cell.cell_id);
  });
}

function drawDualChart(canvas, d1, d2, padLeft = 36, padBottom = 18) {
  const ctx = canvas.getContext('2d');
  const w = canvas.width;
  const h = canvas.height;
  ctx.clearRect(0, 0, w, h);
  ctx.fillStyle = '#070b14';
  ctx.fillRect(0, 0, w, h);

  const vals = [...d1, ...d2].filter(v => v !== null && !Number.isNaN(v));
  const maxV = Math.max(1, ...vals);
  const plotW = w - padLeft - 10;
  const plotH = h - padBottom - 10;

  // Horizontal gridlines & Y-axis labels
  ctx.strokeStyle = 'rgba(148, 163, 184, 0.14)';
  ctx.fillStyle = '#64748b';
  ctx.font = '10px system-ui, sans-serif';
  ctx.lineWidth = 1;
  for (const frac of [0, 0.5, 1]) {
    const y = 10 + (1 - frac) * plotH;
    ctx.beginPath();
    ctx.moveTo(padLeft, y);
    ctx.lineTo(w - 10, y);
    ctx.stroke();
    ctx.fillText(Math.round(maxV * frac).toString(), 4, y + 3);
  }

  function plotSeries(arr, strokeColor, fillColor) {
    ctx.strokeStyle = strokeColor;
    ctx.lineWidth = 1.8;
    ctx.beginPath();
    let started = false;
    let firstX = padLeft;
    let lastX = padLeft;
    for (let i = 0; i < arr.length; i++) {
      if (arr[i] === null) {
        started = false;
        continue;
      }
      const x = padLeft + (i / Math.max(1, arr.length - 1)) * plotW;
      const y = 10 + (1 - arr[i] / maxV) * plotH;
      if (!started) {
        ctx.moveTo(x, y);
        firstX = x;
        started = true;
      } else {
        ctx.lineTo(x, y);
      }
      lastX = x;
    }
    ctx.stroke();

    if (fillColor && started) {
      ctx.lineTo(lastX, 10 + plotH);
      ctx.lineTo(firstX, 10 + plotH);
      ctx.closePath();
      ctx.fillStyle = fillColor;
      ctx.fill();
    }
  }

  plotSeries(d1, '#60a5fa', 'rgba(96, 165, 250, 0.10)');
  plotSeries(d2, '#f59e0b', 'rgba(245, 158, 11, 0.12)');
}

async function inspectCell(cellId) {
  const data = await fetchJson(`/api/cell?id=${encodeURIComponent(cellId)}`);
  const box = document.getElementById('cell-inspector');
  document.getElementById('inspector-title').textContent =
    `${data.cell_id} (${data.site_id}, ${data.cluster}, ${data.vendor}, ${data.band_mhz} MHz) — 5-Min Traffic (MB)`;
  box.classList.remove('hidden');
  drawDualChart(document.getElementById('inspector-chart'), data.day1_traffic_mb, data.day2_traffic_mb);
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
  const maxDur = Math.max(1, ...state.incidents.map(i => i.duration_minutes));

  for (const inc of rows) {
    const tr = document.createElement('tr');
    const barW = Math.max(10, Math.round((inc.duration_minutes / maxDur) * 58));
    tr.innerHTML = `
      <td><strong>${inc.site_id}</strong></td>
      <td>${inc.cluster}</td>
      <td>${inc.cell_ids.join(', ')}</td>
      <td>${inc.start_utc.slice(0, 16).replace('T', ' ')}Z</td>
      <td>
        <div class="dur-wrap">
          <span class="dur-bar ${inc.planned ? 'planned' : ''}" style="width:${barW}px"></span>
          <span>${inc.duration_minutes}m</span>
        </div>
      </td>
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
  const wrap = document.getElementById('handover-brief');
  const longest = [...state.incidents]
    .filter(i => !i.planned)
    .sort((a, b) => b.duration_minutes - a.duration_minutes)
    .slice(0, 3)
    .map(i => `${i.site_id} (${i.duration_minutes}m)`)
    .join(', ');
  const decommCount = state.cells.filter(c => c.status === 'decommissioned').length;

  wrap.innerHTML = `
    <div class="brief-item ok"><strong>Network Volume &amp; Load:</strong> Carried <strong>${s.total_traffic_gb.toFixed(2)} GB</strong> over 48h across 480 cells (${decommCount} decommissioned cleanly) with <strong>${s.mean_prb_pct.toFixed(2)}%</strong> mean PRB utilisation.</div>
    <div class="brief-item danger"><strong>Outages (${s.min_consecutive_down}+ consecutive down rule):</strong> <strong>${s.unplanned_incidents} unplanned</strong> and <strong>${s.planned_incidents} planned</strong> site incidents. Longest unplanned: ${longest || 'None'}.</div>
    <div class="brief-item warn"><strong>Sleeping Cells (Day 2):</strong> <strong>${s.sleeping_cell_count}</strong> suspects flagged (<strong>${s.sleeping_cells.join(', ')}</strong>) — full availability with zero traffic during hours busy on Day 1.</div>
    <div class="brief-item"><strong>Data Quality &amp; Late Feed:</strong> Dropped <strong>${Number(s.duplicates_dropped).toLocaleString()}</strong> duplicates by R1; normalised CHARLIE PRB ratio (0..1) to %; incremental late feed merged: <strong>${s.late_feed_applied ? 'Yes' : 'No'}</strong>.</div>
  `;
}

function renderSleepingCells(suspects) {
  const wrap = document.getElementById('sleeping-cards');
  wrap.innerHTML = '';
  for (const s of suspects) {
    const card = document.createElement('div');
    card.className = 'suspect-card';
    card.innerHTML = `
      <div class="suspect-top">
        <span class="suspect-title">${s.cell_id} &middot; ${s.cluster} &middot; ${s.vendor} ${s.band_mhz} MHz</span>
        <span class="suspect-meta">Day 1: ${s.day1_traffic_gb.toFixed(2)} GB (RRC ${s.day1_avg_rrc.toFixed(1)}) &rarr; Day 2: ${s.day2_traffic_gb.toFixed(2)} GB (RRC ${s.day2_avg_rrc.toFixed(1)})</span>
      </div>
      <div class="suspect-reason">${s.reason}</div>
      <canvas class="suspect-chart" width="520" height="92"></canvas>
    `;
    card.addEventListener('click', () => inspectCell(s.cell_id));
    wrap.appendChild(card);
    drawDualChart(card.querySelector('canvas'), s.day1_hourly_mb, s.day2_hourly_mb, 30, 8);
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

  document.querySelectorAll('.qpill[data-mode]').forEach(btn => {
    btn.addEventListener('click', () => {
      document.getElementById('anomaly-filter').value = btn.dataset.mode;
      applyGridFilters();
    });
  });

  document.getElementById('reset-filters-btn').addEventListener('click', () => {
    document.getElementById('cell-search').value = '';
    document.getElementById('cluster-filter').value = 'ALL';
    document.getElementById('vendor-filter').value = 'ALL';
    document.getElementById('anomaly-filter').value = 'ALL';
    applyGridFilters();
  });
}

init().catch(err => {
  console.error(err);
  alert('Failed to load NOC data: ' + err.message);
});
