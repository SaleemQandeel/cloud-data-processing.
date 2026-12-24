const cfg = window.APP_CONFIG || { API_BASE_URL: "", USE_MOCK_BY_DEFAULT: true };
let useMockMode = Boolean(cfg.USE_MOCK_BY_DEFAULT);
let charts = {};
let pollTimer = null;
let elapsedTimer = null;
const activeJobStarts = {};
let backendDisconnected = false;
let mockDatasets = [
  {
    id: "1797772064740-286953.parquet",
    originalName: "yellow_tripdata_2024-01.parquet",
    fileName: "1797772064740-286953.parquet",
    fileFormat: "parquet",
    fileSize: 49512448,
    input_path: "Files/inputs/1797772064740-286953.parquet",
    oneLakePath: "Files/inputs/1797772064740-286953.parquet",
    uploadedAt: "2026-12-20T14:45:36.723Z"
  }
];
let mockJobs = [
  {
    id: "demo-20261210",
    datasetName: "yellow_tripdata_2024-01.parquet",
    fabricJobId: "741852",
    status: "Completed",
    startTime: "2026-12-10T10:15:00Z",
    endTime: "2026-12-10T10:15:45Z",
    durationSec: 44.76,
    errorMessage: null
  }
];

function normalizeDataset(d) {
  if (!d || typeof d !== "object") return d;
  const id = String(d.id ?? d.dataset_id ?? d.fileName ?? d.filename ?? "");
  return {
    id,
    filename: d.originalName || d.filename || d.fileName || id,
    fileFormat: String(d.fileFormat || d.file_format || "").toLowerCase(),
    fileSize: d.fileSize ?? d.size_bytes ?? 0,
    uploadedAt: d.uploadedAt || d.uploaded_at || "",
    oneLakePath: d.oneLakePath || d.input_path || d.blob_name || "",
  };
}

function normalizeStatus(raw) {
  const s = String(raw || "").trim().toLowerCase();
  if (s === "completed" || s === "succeeded" || s === "success") return "completed";
  if (s === "failed" || s === "error" || s === "cancelled" || s === "canceled") return "failed";
  if (s === "running" || s === "inprogress" || s === "in_progress") return "running";
  if (s === "submitted" || s === "queued" || s === "notstarted" || s === "pending") return "queued";
  return s || "queued";
}

function parseUtcMs(ts) {
  if (!ts) return NaN;
  const s = String(ts).trim().replace(/(\.\d{3})\d+/, "$1");
  const hasZone = /([Zz]|[+-]\d{2}:?\d{2})$/.test(s);
  return Date.parse(hasZone ? s : `${s}Z`);
}

function normalizeJob(j) {
  if (!j || typeof j !== "object") return j;
  const startTime = j.startTime || j.start_time || j.startedAt || j.createdAt || null;
  const endTime = j.endTime || j.end_time || j.completedAt || j.finishedAt || null;
  let durationSec = j.durationSec ?? j.duration_sec ?? j.duration ?? null;
  if (durationSec == null && startTime && endTime) {
    const ms = parseUtcMs(endTime) - parseUtcMs(startTime);
    if (Number.isFinite(ms) && ms >= 0) durationSec = Number((ms / 1000).toFixed(2));
  }
  const errRaw = j.errorMessage ?? j.error_message ?? j.error ?? j.failureReason ?? null;
  const errorMessage = errRaw && typeof errRaw === "object" ? (errRaw.message || JSON.stringify(errRaw)) : errRaw;
  return {
    id: String(j.id ?? j.job_id ?? j.jobId ?? j._id ?? ""),
    datasetName: j.datasetName || j.dataset_name || j.datasetId || j.dataset_id || "-",
    fabricRunId: j.fabricJobId || j.fabric_job_id || j.fabric_run_id || j.fabricRunId || j.databricks_run_id || j.runId || "-",
    statusLabel: j.status || "Submitted",
    status: normalizeStatus(j.status),
    startTime,
    endTime,
    durationSec,
    errorMessage,
  };
}

function unwrapTask(taskObj) {
  if (taskObj && typeof taskObj === "object" && "output" in taskObj) {
    return taskObj.output;
  }
  return taskObj;
}

function normalizeResultsPayload(raw) {
  // Supports both mock_result.json (direct contract object) and Backend's { success, jobId, results: { ..., tasks: { ... } } }
  const root = raw && raw.results ? raw.results : raw || {};
  const tasks = root.tasks || {};

  const timeAgg = unwrapTask(tasks.time_aggregation) || {};
  const lr = (root.linear_regression && Object.keys(root.linear_regression).length ? root.linear_regression : null)
    || (root.models && root.models.linear_regression)
    || unwrapTask(tasks.linear_regression)
    || {};
  const km = (root.kmeans && Object.keys(root.kmeans).length ? root.kmeans : null)
    || (root.models && root.models.kmeans)
    || unwrapTask(tasks.kmeans)
    || {};

  const pickList = (primary, fallback) => {
    if (Array.isArray(primary) && primary.length) return primary;
    if (primary && typeof primary === "object" && !Array.isArray(primary)) {
      const inner = primary.top_zones || primary.zones || primary.correlations || primary.feature_correlations;
      if (Array.isArray(inner) && inner.length) return inner;
    }
    if (Array.isArray(fallback)) return fallback;
    if (fallback && typeof fallback === "object") {
      return fallback.top_zones || fallback.zones || fallback.correlations || fallback.feature_correlations || [];
    }
    return [];
  };

  const topZones = pickList(root.top_zones, unwrapTask(tasks.top_zones));
  const featureCorrelations = pickList(
    root.feature_correlations ?? root.feature_correlation,
    unwrapTask(tasks.feature_correlation)
  );

  const byHour = Array.isArray(root.by_hour) && root.by_hour.length ? root.by_hour : (timeAgg.by_hour || []);
  const byWeekday = Array.isArray(root.by_weekday) && root.by_weekday.length ? root.by_weekday : (timeAgg.by_weekday || []);
  const dataPrep = root.data_prep && Object.keys(root.data_prep).length
    ? root.data_prep
    : (unwrapTask(tasks.data_prep) || {});
  const overview = root.overview && Object.keys(root.overview).length
    ? root.overview
    : (unwrapTask(tasks.overview) || {});

  return {
    meta: root.meta || {},
    overview,
    by_hour: byHour,
    by_weekday: byWeekday,
    top_zones: topZones,
    models: {
      linear_regression: lr,
      kmeans: km,
    },
    timings: root.timings || {},
    data_prep: dataPrep,
    feature_correlations: featureCorrelations,
  };
}

function triggerJsonDownload(filename, payload) {
  const blob = new Blob([JSON.stringify(payload, null, 2)], { type: "application/json" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

function apiUrl(path) {
  return `${cfg.API_BASE_URL.replace(/\/$/, "")}${path}`;
}

function escapeHtml(val) {
  const d = document.createElement("div");
  d.textContent = val == null ? "" : String(val);
  return d.innerHTML;
}

function showAlert(msg, type = "info") {
  document.getElementById("alertBox").innerHTML = `
    <div class="alert alert-${type} alert-dismissible fade show" role="alert">
      ${escapeHtml(msg)}
      <button type="button" class="btn-close" data-bs-dismiss="alert" aria-label="Close"></button>
    </div>`;
}

function formatBytes(bytes) {
  if (!bytes) return "0 B";
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function destroyChart(id) {
  if (charts[id]) {
    charts[id].destroy();
    delete charts[id];
  }
}

function formatElapsed(ms) {
  const total = Math.max(0, Math.floor(ms / 1000));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  const pad = (n) => String(n).padStart(2, "0");
  return h > 0 ? `${h}:${pad(m)}:${pad(s)}` : `${pad(m)}:${pad(s)}`;
}

function parseTimeMs(value) {
  const parsed = parseUtcMs(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function updateElapsed() {
  let earliest = null;
  const now = Date.now();
  document.querySelectorAll(".job-elapsed").forEach((el) => {
    const jobId = el.getAttribute("data-job-id");
    const firstSeen = activeJobStarts[jobId];
    if (!firstSeen) return;
    el.textContent = formatElapsed(now - firstSeen);
    if (earliest == null || firstSeen < earliest) earliest = firstSeen;
  });
  const badge = document.getElementById("liveElapsed");
  if (!badge) return;
  const activeCount = Object.keys(activeJobStarts).length;
  if (!activeCount || earliest == null) {
    badge.classList.add("d-none");
    return;
  }
  badge.classList.remove("d-none");
  badge.textContent = `Running ${activeCount} job(s) — Elapsed ${formatElapsed(now - earliest)}`;
}

function startElapsedTimer() {
  if (!elapsedTimer) {
    elapsedTimer = setInterval(updateElapsed, 1000);
  }
  updateElapsed();
}

function stopElapsedTimer() {
  if (elapsedTimer) {
    clearInterval(elapsedTimer);
    elapsedTimer = null;
  }
  const badge = document.getElementById("liveElapsed");
  if (badge) badge.classList.add("d-none");
}

function setLocalDisconnected(disconnected) {
  backendDisconnected = Boolean(disconnected);
  const modeBadge = document.getElementById("localModeBadge");
  const modeBar = document.getElementById("localModeBar");
  if (modeBadge) modeBadge.classList.toggle("d-none", !backendDisconnected);
  if (modeBar) modeBar.classList.toggle("d-none", !backendDisconnected);
}

function markBackendUnreachable() {
  const badge = document.getElementById("connectionBadge");
  if (badge) {
    badge.className = "badge bg-danger";
    badge.textContent = "Backend Unreachable";
  }
  setLocalDisconnected(true);
}

async function updateModeUI() {
  const badge = document.getElementById("connectionBadge");
  document.getElementById("mockModeSwitch").checked = useMockMode;
  if (useMockMode) {
    badge.className = "badge bg-info text-dark";
    badge.textContent = "Demo Mode (Mock JSON)";
    setLocalDisconnected(false);
    return;
  }
  try {
    // Backend has no /api/health endpoint; verify reachability via GET /api/datasets.
    const res = await fetch(apiUrl("/api/datasets"));
    if (res.ok) {
      badge.className = "badge bg-success";
      badge.textContent = "Live Backend Connected";
      setLocalDisconnected(false);
    } else {
      badge.className = "badge bg-warning text-dark";
      badge.textContent = `Backend HTTP ${res.status}`;
      setLocalDisconnected(false);
    }
  } catch (err) {
    markBackendUnreachable();
  }
}

async function loadDatasets() {
  let list = [];
  if (useMockMode) {
    list = mockDatasets.map(normalizeDataset);
  } else {
    try {
      const res = await fetch(apiUrl("/api/datasets"));
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      list = (data.datasets || []).map(normalizeDataset);
    } catch (err) {
      markBackendUnreachable();
      const tbody = document.getElementById("datasetsTbody");
      const select = document.getElementById("datasetSelect");
      if (tbody) {
        tbody.innerHTML = `<tr><td colspan="5" class="text-center text-muted py-3">No live datasets loaded (backend disconnected).</td></tr>`;
      }
      if (select) {
        select.innerHTML = `<option value="">-- Backend disconnected: no live datasets --</option>`;
      }
      showAlert(
        "Local (Backend Disconnected): live endpoint /api/datasets is unreachable. Benchmark data (benchmark_results.json) and Demo Mode (Mock JSON) still work.",
        "secondary"
      );
      return;
    }
  }

  const tbody = document.getElementById("datasetsTbody");
  const select = document.getElementById("datasetSelect");
  if (!list.length) {
    tbody.innerHTML = `<tr><td colspan="5" class="text-center text-muted py-3">No datasets uploaded yet.</td></tr>`;
    select.innerHTML = `<option value="">-- Upload dataset first --</option>`;
    return;
  }

  tbody.innerHTML = list
    .map(
      (d) => `
      <tr>
        <td class="small"><code>${escapeHtml(d.id)}</code></td>
        <td>${escapeHtml(d.filename)}</td>
        <td><span class="badge bg-light text-dark border">${escapeHtml(d.fileFormat)}</span></td>
        <td>${formatBytes(d.fileSize)}</td>
        <td class="small">${escapeHtml(d.uploadedAt || "-")}</td>
      </tr>`
    )
    .join("");

  select.innerHTML = list
    .map((d) => `<option value="${escapeHtml(d.id)}">${escapeHtml(d.filename)} (${escapeHtml(d.id)})</option>`)
    .join("");
}

async function loadJobs() {
  let jobs = [];
  if (useMockMode) {
    jobs = mockJobs.map(normalizeJob);
  } else {
    try {
      const res = await fetch(apiUrl("/api/jobs"));
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      jobs = (data.jobs || []).map(normalizeJob);

      // Backend updates Fabric status when querying GET /api/jobs/:id for active jobs.
      const activeToRefresh = jobs.filter((j) => j.status === "queued" || j.status === "running");
      if (activeToRefresh.length) {
        const refreshed = await Promise.all(
          activeToRefresh.map(async (activeJob) => {
            try {
              const detailRes = await fetch(apiUrl(`/api/jobs/${encodeURIComponent(activeJob.id)}`));
              if (!detailRes.ok) return activeJob;
              const detailData = await detailRes.json();
              return detailData.job ? normalizeJob(detailData.job) : activeJob;
            } catch (_) {
              return activeJob;
            }
          })
        );
        const byId = Object.fromEntries(refreshed.map((j) => [j.id, j]));
        jobs = jobs.map((j) => byId[j.id] || j);
      }
    } catch (err) {
      markBackendUnreachable();
      if (pollTimer) {
        clearInterval(pollTimer);
        pollTimer = null;
      }
      stopElapsedTimer();
      Object.keys(activeJobStarts).forEach((id) => delete activeJobStarts[id]);
      const jobsTbody = document.getElementById("jobsTbody");
      if (jobsTbody) {
        jobsTbody.innerHTML = `<tr><td colspan="8" class="text-center text-muted py-3">No live jobs loaded (backend disconnected).</td></tr>`;
      }
      showAlert(
        "Local (Backend Disconnected): live endpoint /api/jobs is unreachable. The Benchmark tab still loads benchmark_results.json locally, and Demo Mode (Mock JSON) works without a backend.",
        "secondary"
      );
      return;
    }
  }

  const tbody = document.getElementById("jobsTbody");
  if (!jobs.length) {
    tbody.innerHTML = `<tr><td colspan="8" class="text-center text-muted py-3">No jobs submitted yet.</td></tr>`;
    return;
  }

  let hasActive = false;
  const activeIds = [];
  const now = Date.now();
  jobs.forEach((j) => {
    if (j.status === "queued" || j.status === "running") {
      hasActive = true;
      activeIds.push(j.id);
      if (!activeJobStarts[j.id]) {
        activeJobStarts[j.id] = parseTimeMs(j.startTime) ?? now;
      }
    }
  });
  Object.keys(activeJobStarts).forEach((id) => {
    if (!activeIds.includes(id)) delete activeJobStarts[id];
  });

  tbody.innerHTML = jobs
    .map((j) => {
      const isActive = j.status === "queued" || j.status === "running";
      const badgeCls = {
        queued: "bg-secondary",
        running: "bg-warning text-dark",
        completed: "bg-success",
        failed: "bg-danger",
      }[j.status] || "bg-secondary";
      const durationCell = isActive
        ? `<span class="job-elapsed" data-job-id="${escapeHtml(j.id)}">${formatElapsed(now - activeJobStarts[j.id])}</span>`
        : escapeHtml(j.durationSec != null ? j.durationSec : "-");

      const errHtml = j.errorMessage ? `<div class="small text-danger">${escapeHtml(j.errorMessage)}</div>` : "";
      const actions = useMockMode
        ? `<button class="btn btn-sm btn-outline-primary" onclick="loadMockResult()">View</button>`
        : j.status === "completed"
        ? `<button class="btn btn-sm btn-outline-primary me-1" onclick="loadJobResult('${escapeHtml(j.id)}')">View</button>
           <button class="btn btn-sm btn-outline-success" type="button" onclick="downloadJobResult('${escapeHtml(j.id)}')">JSON</button>`
        : `<button class="btn btn-sm btn-outline-secondary" onclick="loadJobResult('${escapeHtml(j.id)}')">Check</button>`;

      return `
        <tr>
          <td><code>${escapeHtml(j.id)}</code></td>
          <td>${escapeHtml(j.datasetName)}</td>
          <td>${escapeHtml(j.fabricRunId)}</td>
          <td><span class="badge ${badgeCls}">${escapeHtml(j.statusLabel)}</span>${errHtml}</td>
          <td class="small">${escapeHtml(j.startTime || "-")}</td>
          <td class="small">${escapeHtml(j.endTime || "-")}</td>
          <td>${durationCell}</td>
          <td>${actions}</td>
        </tr>`;
    })
    .join("");

  if (!useMockMode && hasActive && !pollTimer) {
    pollTimer = setInterval(loadJobs, 5000);
  } else if ((!hasActive || useMockMode) && pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
  if (!useMockMode && hasActive) {
    startElapsedTimer();
  } else {
    stopElapsedTimer();
  }
}

async function loadMockResult() {
  const res = await fetch("mock_result.json");
  const data = await res.json();
  renderAnalysisResult(normalizeResultsPayload(data));
  bootstrap.Tab.getOrCreateInstance(document.getElementById("overview-tab")).show();
}

async function loadJobResult(jobId) {
  try {
    const jobRes = await fetch(apiUrl(`/api/jobs/${encodeURIComponent(jobId)}`));
    const jobData = await jobRes.json();
    if (!jobRes.ok) {
      showAlert(jobData.error || jobData.message || "Failed to load job details", "danger");
      return;
    }
    const job = normalizeJob(jobData.job || jobData);
    if (job.status !== "completed") {
      showAlert(`Job ${jobId} status is '${job.statusLabel}'. Results are available once Completed.`, "info");
      loadJobs();
      return;
    }

    const resResp = await fetch(apiUrl(`/api/jobs/${encodeURIComponent(jobId)}/results`));
    const resData = await resResp.json();
    if (!resResp.ok) {
      showAlert(resData.error || resData.message || "Failed to load job results", "danger");
      return;
    }
    renderAnalysisResult(normalizeResultsPayload(resData));
    bootstrap.Tab.getOrCreateInstance(document.getElementById("overview-tab")).show();
  } catch (err) {
    showAlert(`Error loading job ${jobId}: ${err.message}`, "danger");
  }
}

async function downloadJobResult(jobId) {
  try {
    const res = await fetch(apiUrl(`/api/jobs/${encodeURIComponent(jobId)}/results`));
    const data = await res.json();
    if (!res.ok) {
      showAlert(data.error || data.message || "Failed to download results", "danger");
      return;
    }
    triggerJsonDownload(`${jobId}_result.json`, data.results || data);
  } catch (err) {
    showAlert(`Failed to download result JSON: ${err.message}`, "danger");
  }
}

function renderAnalysisResult(res) {
  const meta = res.meta || {};
  document.getElementById("metaRunId").textContent = meta.run_id || "-";
  document.getElementById("metaMonths").textContent = (meta.months || []).join(", ") || "-";
  document.getElementById("metaSpark").textContent = meta.spark_version || "-";
  document.getElementById("metaResultFile").textContent = meta.result_file || meta.output_dir || "-";
  const workerText = meta.workers != null ? `${meta.workers} executors / ${meta.cores || "?"} cores` : "N/A";
  document.getElementById("metaCluster").textContent = workerText;

  // Overview KPIs
  const ov = res.overview || {};
  document.getElementById("kpiTotalTrips").textContent = (ov.total_trips || 0).toLocaleString();
  document.getElementById("kpiAvgFare").textContent = `$${(ov.avg_fare || 0).toFixed(2)}`;
  document.getElementById("kpiAvgDist").textContent = `${(ov.avg_distance_miles || 0).toFixed(2)} mi`;
  document.getElementById("kpiAvgDur").textContent = `${(ov.avg_duration_min || 0).toFixed(1)} min`;
  document.getElementById("kpiRevenue").textContent = `$${Math.round(ov.total_revenue || 0).toLocaleString()}`;

  // Data Prep Section
  document.getElementById("prepRawRows").textContent = (meta.rows_raw || 0).toLocaleString();
  document.getElementById("prepCleanRows").textContent = (meta.rows_clean || 0).toLocaleString();
  const prep = res.data_prep || {};
  const before = prep.before_measures || {};
  const after = prep.after_measures || {};
  document.getElementById("prepColCount").textContent = before.column_count || "-";

  document.getElementById("prepOpsList").innerHTML = (prep.operations_applied || [])
    .map((op) => `<li>${escapeHtml(op)}</li>`)
    .join("") || `<li class="text-muted">Standard cleaning applied</li>`;

  document.getElementById("prepColStatsTbody").innerHTML = (before.column_stats || [])
    .map((c) => `<tr><td>${escapeHtml(c.column)}</td><td>${c.missing_count} (${c.missing_percent}%)</td><td>${c.distinct_count}</td></tr>`)
    .join("") || `<tr><td colspan="3" class="text-muted">No column breakdown available.</td></tr>`;

  document.getElementById("prepNumericTbody").innerHTML = (after.numeric_summary || [])
    .map((n) => `<tr><td>${escapeHtml(n.column)}</td><td>${n.min}</td><td>${n.max}</td><td>${n.mean}</td><td>${n.median ?? "-"}</td><td>${n.stddev}</td></tr>`)
    .join("") || `<tr><td colspan="6" class="text-muted">No numeric summary available.</td></tr>`;

  // Correlation Chart
  destroyChart("corrChart");
  const corrs = res.feature_correlations || [];
  if (corrs.length) {
    charts.corrChart = new Chart(document.getElementById("corrChart"), {
      type: "bar",
      data: {
        labels: corrs.map((c) => c.feature),
        datasets: [{ label: "Pearson r vs fare_amount", data: corrs.map((c) => c.pearson_r), backgroundColor: "#1b365d" }],
      },
      options: { responsive: true, maintainAspectRatio: false, scales: { y: { min: -1, max: 1 } } },
    });
  }

  // Hourly Chart
  destroyChart("hourChart");
  const byHour = res.by_hour || [];
  charts.hourChart = new Chart(document.getElementById("hourChart"), {
    type: "bar",
    data: {
      labels: byHour.map((h) => `${h.hour}:00`),
      datasets: [
        { label: "Trips", data: byHour.map((h) => h.trips), backgroundColor: "#0d6efd", yAxisID: "y" },
        { label: "Avg Fare ($)", data: byHour.map((h) => h.avg_fare), type: "line", borderColor: "#dc3545", yAxisID: "y1" },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      scales: {
        y: { type: "linear", position: "left" },
        y1: { type: "linear", position: "right", grid: { drawOnChartArea: false } },
      },
    },
  });

  // Weekday Chart
  destroyChart("weekdayChart");
  const byDay = res.by_weekday || [];
  charts.weekdayChart = new Chart(document.getElementById("weekdayChart"), {
    type: "bar",
    data: {
      labels: byDay.map((d) => d.name),
      datasets: [{ label: "Trips", data: byDay.map((d) => d.trips), backgroundColor: "#198754" }],
    },
    options: { responsive: true, maintainAspectRatio: false },
  });

  // Top Zones Chart & Table
  const zones = res.top_zones || [];
  document.getElementById("topZonesTbody").innerHTML = zones
    .map((z, idx) => `<tr><td>${idx + 1}</td><td>${z.zone_id}</td><td>${escapeHtml(z.zone_name || "-")}</td><td>${z.trips.toLocaleString()}</td><td>$${z.avg_fare.toFixed(2)}</td></tr>`)
    .join("");
  destroyChart("zonesChart");
  charts.zonesChart = new Chart(document.getElementById("zonesChart"), {
    type: "bar",
    data: {
      labels: zones.map((z) => `Zone ${z.zone_id}`),
      datasets: [{ label: "Trips", data: zones.map((z) => z.trips), backgroundColor: "#1b365d" }],
    },
    options: { indexAxis: "y", responsive: true, maintainAspectRatio: false },
  });

  // Linear Regression
  const lr = (res.models || {}).linear_regression || {};
  const m = lr.metrics || {};
  document.getElementById("lrRmse").textContent = m.rmse ?? "-";
  document.getElementById("lrMae").textContent = m.mae ?? "-";
  document.getElementById("lrR2").textContent = m.r2 ?? "-";
  document.getElementById("lrMetaText").textContent = `Intercept: ${lr.intercept ?? "-"} | Train rows: ${(lr.train_rows || 0).toLocaleString()} | Test rows: ${(lr.test_rows || 0).toLocaleString()}`;

  document.getElementById("lrCoefTbody").innerHTML = Object.entries(lr.coefficients || {})
    .map(([feat, val]) => `<tr><td><code>${escapeHtml(feat)}</code></td><td>${val}</td></tr>`)
    .join("");

  destroyChart("lrScatterChart");
  const preds = lr.sample_predictions || [];
  charts.lrScatterChart = new Chart(document.getElementById("lrScatterChart"), {
    type: "scatter",
    data: {
      datasets: [{ label: "Actual vs Predicted ($)", data: preds.map((p) => ({ x: p.actual, y: p.predicted })), backgroundColor: "#0d6efd" }],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      scales: { x: { title: { display: true, text: "Actual Fare ($)" } }, y: { title: { display: true, text: "Predicted Fare ($)" } } },
    },
  });

  // K-Means
  const km = (res.models || {}).kmeans || {};
  document.getElementById("kmK").textContent = km.k ?? "-";
  document.getElementById("kmSilhouette").textContent = km.silhouette ?? "-";
  document.getElementById("kmClustersTbody").innerHTML = (km.clusters || [])
    .map((c) => `<tr><td>Cluster ${c.id}</td><td>${c.size.toLocaleString()}</td><td>${c.centroid.trip_distance}</td><td>$${c.centroid.fare_amount}</td></tr>`)
    .join("");

  destroyChart("kmScatterChart");
  const clusterColors = ["#1b365d", "#0d6efd", "#198754", "#dc3545", "#fd7e14", "#6f42c1"];
  const groupedPts = {};
  (km.sample_points || []).forEach((pt) => {
    if (!groupedPts[pt.cluster]) groupedPts[pt.cluster] = [];
    groupedPts[pt.cluster].push({ x: pt.trip_distance, y: pt.fare_amount });
  });
  charts.kmScatterChart = new Chart(document.getElementById("kmScatterChart"), {
    type: "scatter",
    data: {
      datasets: Object.entries(groupedPts).map(([cid, pts]) => ({
        label: `Cluster ${cid}`,
        data: pts,
        backgroundColor: clusterColors[Number(cid) % clusterColors.length],
      })),
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      scales: { x: { title: { display: true, text: "Trip Distance (mi)" } }, y: { title: { display: true, text: "Fare Amount ($)" } } },
    },
  });

  // Stage Timings
  const tm = res.timings || {};
  document.getElementById("timingsClusterNote").textContent = `Total: ${tm.total ?? "-"}s (${workerText})`;
  destroyChart("timingsChart");
  charts.timingsChart = new Chart(document.getElementById("timingsChart"), {
    type: "bar",
    data: {
      labels: ["load_clean", "analytics", "linear_regression", "kmeans", "total"],
      datasets: [{ label: "Execution Time (sec)", data: [tm.load_clean, tm.analytics, tm.linear_regression, tm.kmeans, tm.total], backgroundColor: ["#6c757d", "#0d6efd", "#198754", "#fd7e14", "#1b365d"] }],
    },
    options: { responsive: true, maintainAspectRatio: false },
  });
}

document.getElementById("mockModeSwitch").addEventListener("change", (e) => {
  const wasDisconnected = backendDisconnected;
  useMockMode = e.target.checked;
  updateModeUI();
  if (useMockMode && wasDisconnected) {
    const alertBox = document.getElementById("alertBox");
    if (alertBox) alertBox.innerHTML = "";
  }
  loadDatasets();
  loadJobs();
});

document.getElementById("loadDemoBtn").addEventListener("click", loadMockResult);

document.getElementById("uploadForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  const fileInput = document.getElementById("datasetFileInput");
  if (!fileInput.files.length) return;

  if (useMockMode) {
    const file = fileInput.files[0];
    const ext = file.name.split(".").pop().toLowerCase();
    mockDatasets.unshift({
      id: `${Date.now()}.${ext}`,
      originalName: file.name,
      fileName: file.name,
      fileFormat: ext,
      fileSize: file.size,
      uploadedAt: new Date().toISOString(),
    });
    showAlert(`Demo Mode: added '${file.name}' to local list.`, "success");
    fileInput.value = "";
    loadDatasets();
    return;
  }

  const file = fileInput.files[0];
  if (file.size > 100 * 1024 * 1024) {
    showAlert("File exceeds the 100 MB backend upload limit.", "warning");
    return;
  }

  const btn = document.getElementById("uploadSubmitBtn");
  btn.disabled = true;
  btn.textContent = "Uploading...";
  try {
    const formData = new FormData();
    formData.append("dataset", file);
    const res = await fetch(apiUrl("/api/datasets/upload"), { method: "POST", body: formData });
    const data = await res.json();
    if (!res.ok || data.success === false) {
      showAlert(data.error || data.message || "Upload failed", "danger");
      return;
    }
    const ds = normalizeDataset(data.dataset);
    showAlert(`Uploaded '${ds.filename}' to OneLake (Files/inputs/).`, "success");
    fileInput.value = "";
    loadDatasets();
  } catch (err) {
    showAlert(`Upload error: ${err.message}`, "danger");
  } finally {
    btn.disabled = false;
    btn.textContent = "Upload Dataset";
  }
});

document.getElementById("jobForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  const dsId = document.getElementById("datasetSelect").value;
  if (!dsId) {
    showAlert("Select a dataset first.", "warning");
    return;
  }

  const monthsStr = document
    .getElementById("monthsInput")
    .value.split(",")
    .map((s) => s.trim())
    .filter(Boolean)
    .join(",");

  // Backend expects string datasetId, singular operation, comma-separated months string, and executors/workers.
  const payload = {
    operation: document.getElementById("operationsInput").value.trim() || "all",
    datasetId: String(dsId),
    executors: 1,
    missing_strategy: document.getElementById("missingStrategySelect").value,
    drop_duplicates: document.getElementById("dropDuplicatesCheck").checked,
    filter_expr: document.getElementById("filterExprInput").value.trim(),
    months: monthsStr,
    k_clusters: Number(document.getElementById("kClustersInput").value || 4),
    workers: 1,
  };

  if (useMockMode) {
    showAlert("Demo Mode: loading simulated Spark NYC Taxi output matching api_contract.schema.json.", "info");
    await loadMockResult();
    return;
  }

  try {
    const res = await fetch(apiUrl("/api/jobs/run"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await res.json();
    if (!res.ok || data.success === false) {
      showAlert(data.error || data.message || "Failed to submit job", "danger");
      return;
    }
    const jobId = (data.job && (data.job.id || data.job.job_id || data.job.jobId)) || data.jobId || data.id || "";
    showAlert(`Job ${jobId} submitted to Microsoft Fabric.`, "success");
    loadJobs();
    bootstrap.Tab.getOrCreateInstance(document.getElementById("jobs-tab")).show();
  } catch (err) {
    showAlert(`Submit error: ${err.message}`, "danger");
  }
});

let benchmarkData = { baseline: null, optimized: null };

document.addEventListener("DOMContentLoaded", async () => {
  const modeSelect = document.getElementById("benchmarkModeSelect");
  if (modeSelect) {
    modeSelect.addEventListener("change", () => renderBenchmarkView());
  }
  await updateModeUI();
  await loadDatasets();
  await loadJobs();
  await loadBenchmark();
  if (useMockMode) {
    await loadMockResult();
    bootstrap.Tab.getOrCreateInstance(document.getElementById("upload-tab")).show();
  }
});


async function loadBenchmark() {
  const metaEl = document.getElementById("benchmarkMeta");
  const tbody = document.getElementById("benchmarkTbody");
  if (!metaEl || !tbody) return;
  try {
    const baseRes = await fetch("benchmark_results.json", { cache: "no-store" });
    if (!baseRes.ok) throw new Error(`HTTP ${baseRes.status}`);
    const baseline = await baseRes.json();

    let optimized = null;
    try {
      const optRes = await fetch("benchmark_results_optimized.json", { cache: "no-store" });
      if (optRes.ok) optimized = await optRes.json();
    } catch (_err) {
      optimized = null;
    }

    benchmarkData = { baseline, optimized };
    renderBenchmarkView();
  } catch (err) {
    benchmarkData = { baseline: null, optimized: null };
    metaEl.textContent = `Could not load benchmark_results.json (${err.message}). Run Fabric_Taxi_Benchmark.ipynb manually and copy the result next to index.html.`;
    tbody.innerHTML = `<tr><td colspan="10" class="text-center text-muted py-3">No benchmark data available.</td></tr>`;
    destroyChart("speedupChart");
    destroyChart("efficiencyChart");
  }
}

function renderBenchmarkView() {
  const modeSelect = document.getElementById("benchmarkModeSelect");
  let mode = modeSelect ? modeSelect.value : "compare";
  const baseline = benchmarkData.baseline;
  const optimized = benchmarkData.optimized;
  if (!baseline && !optimized) return;
  if (mode === "optimized" && !optimized) mode = "baseline";
  if (mode === "compare" && !optimized) mode = "baseline";

  const active = mode === "optimized" ? optimized : baseline;
  const cluster = active.cluster || {};
  const workload = active.workload || {};
  const metaEl = document.getElementById("benchmarkMeta");
  const tbody = document.getElementById("benchmarkTbody");
  const partitionsText = workload.partitions != null ? workload.partitions : "n/a";
  const fixedText = workload.partitions_fixed === false ? "not fixed" : "fixed";
  const inputRowsText = workload.input_rows != null ? Number(workload.input_rows).toLocaleString() : "-";

  if (mode === "compare") {
    const b1 = (baseline.rounds || []).find((r) => r.executors_requested === 1);
    const b2 = (baseline.rounds || []).find((r) => r.executors_requested === 2);
    const b8 = (baseline.rounds || []).find((r) => r.executors_requested === 8);
    const o1 = (optimized.rounds || []).find((r) => r.executors_requested === 1);
    const o2 = (optimized.rounds || []).find((r) => r.executors_requested === 2);
    const o8 = (optimized.rounds || []).find((r) => r.executors_requested === 8);
    const s2b = (baseline.scaling || []).find((s) => s.executors === 2);
    const s2o = (optimized.scaling || []).find((s) => s.executors === 2);
    const s4b = (baseline.scaling || []).find((s) => s.executors === 4);
    const s4o = (optimized.scaling || []).find((s) => s.executors === 4);
    const pct = (b, o) => (b && o ? `${(((o - b) / b) * 100).toFixed(1)}%` : "-");
    const cross = b1 && o8 ? `${(b1.avg_groupby_sec / o8.avg_groupby_sec).toFixed(2)}x` : "-";

    metaEl.innerHTML = `
      <strong>${escapeHtml(active.platform || "Microsoft Fabric")}</strong> |
      ${escapeHtml(cluster.pool || "N/A")} - ${escapeHtml(cluster.node_size || "N/A")} node
      (${escapeHtml(cluster.vcpus ?? "-")} vCPUs, ${escapeHtml(cluster.memory_gb ?? "-")} GB) |
      ${escapeHtml(inputRowsText)} rows | Partitions: <strong>${escapeHtml(partitionsText)}</strong> (${fixedText}) |
      Timed runs: ${escapeHtml(workload.timed_runs ?? "-")}
      <div class="mt-1">
        <span class="badge bg-primary me-1">groupBy Gain</span>
        N=1: ${b1?.avg_groupby_sec?.toFixed(3) ?? "-"}s -&gt; <strong>${o1?.avg_groupby_sec?.toFixed(3) ?? "-"}s (${pct(b1?.avg_groupby_sec, o1?.avg_groupby_sec)})</strong> |
        N=2: ${b2?.avg_groupby_sec?.toFixed(3) ?? "-"}s -&gt; <strong>${o2?.avg_groupby_sec?.toFixed(3) ?? "-"}s (${pct(b2?.avg_groupby_sec, o2?.avg_groupby_sec)}, Eff ${s2b ? (s2b.groupby_efficiency * 100).toFixed(1) : "-"}% -&gt; ${s2o ? (s2o.groupby_efficiency * 100).toFixed(1) : "-"}%)</strong> |
        N=8: ${b8?.avg_groupby_sec?.toFixed(3) ?? "-"}s -&gt; <strong>${o8?.avg_groupby_sec?.toFixed(3) ?? "-"}s (${pct(b8?.avg_groupby_sec, o8?.avg_groupby_sec)}, ${cross} vs baseline T1)</strong>
      </div>
      <div class="text-muted mt-1">
        <span class="badge bg-success me-1">ML Trade-off</span>
        N=4 Eff ${s4b ? (s4b.ml_efficiency * 100).toFixed(1) : "-"}% -&gt; ${s4o ? (s4o.ml_efficiency * 100).toFixed(1) : "-"}%; slight slowdown at N=1,2,8 from single-pass cache overhead, aggregationDepth=3 on 6 features, and hash-key skew.
      </div>`;
  } else {
    const modeTag = mode === "optimized" ? "Optimized (shuffle=32, key-aligned)" : "Baseline (default Spark config)";
    metaEl.innerHTML = `
      <strong>${escapeHtml(active.platform || "Microsoft Fabric")}</strong> |
      <strong>${escapeHtml(modeTag)}</strong> |
      ${escapeHtml(cluster.pool || "N/A")} - ${escapeHtml(cluster.node_size || "N/A")} node
      (${escapeHtml(cluster.vcpus ?? "-")} vCPUs, ${escapeHtml(cluster.memory_gb ?? "-")} GB) |
      ${escapeHtml(inputRowsText)} rows | Partitions: <strong>${escapeHtml(partitionsText)}</strong> (${fixedText}) |
      Timed runs: ${escapeHtml(workload.timed_runs ?? "-")} |
      Generated: ${escapeHtml(active.generated_at || "-")}`;
  }

  const refScaling = (mode === "optimized" ? optimized : baseline).scaling || [];
  const labels = refScaling.map((s) => `N=${s.executors}`);
  const idealSpeedup = refScaling.map((s) => s.executors);
  const idealEfficiency = refScaling.map((s) => (s.executors ? 1.0 : null));

  const speedupDatasets = [];
  const efficiencyDatasets = [];

  const pushSeries = (ds, labelPrefix, isDashed, gbColor, mlColor, width) => {
    const sc = ds.scaling || [];
    const dash = isDashed ? [6, 4] : [];
    const pointR = isDashed ? 3 : 4;
    speedupDatasets.push({
      label: `groupBy ${labelPrefix}`,
      data: sc.map((s) => s.groupby_speedup),
      borderColor: gbColor,
      borderDash: dash,
      borderWidth: width,
      pointRadius: pointR,
      tension: 0.2,
      fill: false,
      spanGaps: true,
    });
    speedupDatasets.push({
      label: `ML ${labelPrefix}`,
      data: sc.map((s) => s.ml_speedup),
      borderColor: mlColor,
      borderDash: dash,
      borderWidth: width,
      pointRadius: pointR,
      tension: 0.2,
      fill: false,
      spanGaps: true,
    });
    efficiencyDatasets.push({
      label: `groupBy ${labelPrefix}`,
      data: sc.map((s) => s.groupby_efficiency),
      borderColor: gbColor,
      borderDash: dash,
      borderWidth: width,
      pointRadius: pointR,
      tension: 0.2,
      fill: false,
      spanGaps: true,
    });
    efficiencyDatasets.push({
      label: `ML ${labelPrefix}`,
      data: sc.map((s) => s.ml_efficiency),
      borderColor: mlColor,
      borderDash: dash,
      borderWidth: width,
      pointRadius: pointR,
      tension: 0.2,
      fill: false,
      spanGaps: true,
    });
  };

  if (mode === "compare") {
    pushSeries(optimized, "Optimized", false, "#0d6efd", "#198754", 2.5);
    pushSeries(baseline, "Baseline", true, "#93c5fd", "#86efac", 1.8);
  } else if (mode === "optimized") {
    pushSeries(optimized, "Optimized", false, "#0d6efd", "#198754", 2.4);
  } else {
    pushSeries(baseline, "Baseline", false, "#0d6efd", "#198754", 2.4);
  }

  speedupDatasets.push({
    label: "Ideal Speedup (N)",
    data: idealSpeedup,
    borderColor: "#adb5bd",
    borderDash: [3, 3],
    pointRadius: 0,
    fill: false,
    spanGaps: true,
  });
  efficiencyDatasets.push({
    label: "Ideal Efficiency (1.0)",
    data: idealEfficiency,
    borderColor: "#adb5bd",
    borderDash: [3, 3],
    pointRadius: 0,
    fill: false,
    spanGaps: true,
  });

  destroyChart("speedupChart");
  charts.speedupChart = new Chart(document.getElementById("speedupChart"), {
    type: "line",
    data: { labels, datasets: speedupDatasets },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      scales: {
        x: { title: { display: true, text: "Executors (N)" } },
        y: { beginAtZero: true, title: { display: true, text: "Speedup (T1 / Tn)" } },
      },
    },
  });

  destroyChart("efficiencyChart");
  charts.efficiencyChart = new Chart(document.getElementById("efficiencyChart"), {
    type: "line",
    data: { labels, datasets: efficiencyDatasets },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      scales: {
        x: { title: { display: true, text: "Executors (N)" } },
        y: { beginAtZero: true, suggestedMax: 1.05, title: { display: true, text: "Efficiency (Speedup / N)" } },
      },
    },
  });

  const fmt = (value, digits = 3) => (value == null ? "-" : Number(value).toFixed(digits));
  const raw = (value) => (value == null ? "not recorded" : escapeHtml(value));
  const buildRows = (ds, badgeHtml) => {
    const scByN = {};
    (ds.scaling || []).forEach((s) => { scByN[s.executors] = s; });
    return (ds.rounds || []).map((r) => {
      const sRow = scByN[r.executors_requested] || {};
      return `<tr>
        <td>${badgeHtml}</td>
        <td>${escapeHtml(r.executors_requested)} / ${raw(r.executors_actual)}</td>
        <td>${raw(r.partitions)}</td>
        <td>${escapeHtml((r.rows ?? 0).toLocaleString())}</td>
        <td>${fmt(r.avg_groupby_sec)}</td>
        <td>${fmt(r.avg_ml_sec)}</td>
        <td>${fmt(sRow.groupby_speedup, 4)}</td>
        <td>${fmt(sRow.groupby_efficiency, 4)}</td>
        <td>${fmt(sRow.ml_speedup, 4)}</td>
        <td>${fmt(sRow.ml_efficiency, 4)}</td>
      </tr>`;
    });
  };

  let allRows = [];
  if (mode === "compare") {
    allRows = allRows
      .concat(buildRows(baseline, '<span class="badge bg-secondary">Baseline</span>'))
      .concat(buildRows(optimized, '<span class="badge bg-primary">Optimized</span>'));
  } else if (mode === "optimized") {
    allRows = buildRows(optimized, '<span class="badge bg-primary">Optimized</span>');
  } else {
    allRows = buildRows(baseline, '<span class="badge bg-secondary">Baseline</span>');
  }

  tbody.innerHTML = allRows.length
    ? allRows.join("")
    : `<tr><td colspan="10" class="text-center text-muted py-3">No benchmark rounds recorded.</td></tr>`;
}
