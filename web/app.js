const startButton = document.getElementById("start");
const resetButton = document.getElementById("reset");
const workerCountSelect = document.getElementById("worker-count");
const statusEl = document.getElementById("status");
const workerLabelEl = document.getElementById("worker-label");
const corpusInputEl = document.getElementById("corpus-input");
const jobNameEl = document.getElementById("job-name");
const chunkSizeEl = document.getElementById("chunk-size");
const applyConfigButton = document.getElementById("apply-config");
const createJobButton = document.getElementById("create-job");
const deleteJobButton = document.getElementById("delete-job");
const cancelJobButton = document.getElementById("cancel-job");
const retryFailedButton = document.getElementById("retry-failed");
const newJobButton = document.getElementById("new-job");
const refreshJobsButton = document.getElementById("refresh-jobs");
const downloadResultsButton = document.getElementById("download-results");
const errorBannerEl = document.getElementById("error-banner");
const jobsListEl = document.getElementById("jobs-list");
const workersListEl = document.getElementById("workers-list");
const selectedJobLabelEl = document.getElementById("selected-job-label");
const apiKeyEl = document.getElementById("api-key");
const saveApiKeyButton = document.getElementById("save-api-key");
const streamStateEl = document.getElementById("stream-state");
const heroStateEl = document.getElementById("hero-state");
const overviewStateEl = document.getElementById("overview-state");
const progressFillEl = document.getElementById("progress-fill");
const progressValueEl = document.getElementById("progress-value");
const taskBoardEl = document.getElementById("task-board");
const taskSummaryEl = document.getElementById("task-summary");
const showOfflineWorkersEl = document.getElementById("show-offline-workers");
const workersOnlineEl = document.getElementById("workers-online");
const workersBusyEl = document.getElementById("workers-busy");
const workersOfflineEl = document.getElementById("workers-offline");
const kpiChunksEl = document.getElementById("kpi-chunks");
const kpiChunkSizeEl = document.getElementById("kpi-chunk-size");
const kpiWorkersEl = document.getElementById("kpi-workers");
const kpiFailedEl = document.getElementById("kpi-failed");
const kpiLinesEl = document.getElementById("kpi-lines");
const kpiCharsEl = document.getElementById("kpi-chars");
const kpiFinishedEl = document.getElementById("kpi-finished");
const topWordsEl = document.getElementById("top-words");

let running = false;
let localWorkers = [];
let browserRuntimes = new Map();
let selectedJobId = null;
let jobsCache = [];
let workersCache = [];
let heartbeatTimer = null;
let eventSource = null;
let activeRun = null;
let lastRenderedJob = null;
let apiKey = localStorage.getItem("swarm-compute-api-key") || "";
let runtimeRequestId = 0;

apiKeyEl.value = apiKey;

function escapeHTML(value = "") {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function formatNumber(value) {
  return new Intl.NumberFormat().format(Number(value || 0));
}

function formatTime(value) {
  if (!value) {
    return "unknown";
  }
  return new Date(value).toLocaleString([], {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function formatRelativeTime(value) {
  if (!value) {
    return "just now";
  }

  const timestamp = new Date(value).getTime();
  if (Number.isNaN(timestamp)) {
    return "just now";
  }

  const diffSeconds = Math.round((Date.now() - timestamp) / 1000);
  const units = [
    ["day", 86400],
    ["hour", 3600],
    ["minute", 60],
  ];
  const formatter = new Intl.RelativeTimeFormat("en", { numeric: "auto" });
  for (const [unit, size] of units) {
    if (Math.abs(diffSeconds) >= size) {
      return formatter.format(-Math.round(diffSeconds / size), unit);
    }
  }
  return formatter.format(-diffSeconds, "second");
}

function normalizeState(state = "") {
  return String(state || "idle").toLowerCase();
}

function stateTone(state = "") {
  switch (normalizeState(state)) {
    case "done":
      return "tone-completed";
    case "assigned":
    case "running":
      return "tone-running";
    case "completed":
      return "tone-completed";
    case "failed":
    case "attention":
      return "tone-failed";
    case "canceled":
      return "tone-canceled";
    case "queued":
      return "tone-queued";
    case "empty":
    case "idle":
      return "tone-empty";
    case "error":
      return "tone-error";
    default:
      return "tone-neutral";
  }
}

function stateLabel(state = "") {
  const normalized = normalizeState(state);
  switch (normalized) {
    case "done":
      return "Done";
    case "assigned":
    case "running":
      return "Running";
    case "completed":
      return "Completed";
    case "failed":
      return "Failed";
    case "attention":
      return "Needs attention";
    case "canceled":
      return "Canceled";
    case "queued":
      return "Queued";
    case "empty":
      return "Empty";
    case "idle":
      return "Idle";
    default:
      return normalized
        .split(/[-_\s]+/)
        .filter(Boolean)
        .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
        .join(" ");
  }
}

function updateBadge(element, state, text) {
  element.className = `state-badge ${stateTone(state)}`;
  element.textContent = text || stateLabel(state);
}

function updateLiveSync(state) {
  const mapping = {
    connected: { text: "Live sync connected", tone: "completed" },
    connecting: { text: "Live sync connecting", tone: "running" },
    reconnecting: { text: "Live sync reconnecting", tone: "failed" },
    "auth-error": { text: "Live sync blocked by auth", tone: "error" },
    disconnected: { text: "Live sync offline", tone: "neutral" },
  };
  const next = mapping[state] || mapping.disconnected;
  streamStateEl.className = `status-chip ${stateTone(next.tone)}`;
  streamStateEl.textContent = next.text;
}

function progressStats(data) {
  const total = Number(data?.totalChunks ?? data?.totalTasks ?? 0);
  const completed = Number(data?.completedChunks ?? data?.completedTasks ?? 0);
  const failed = Number(data?.failedChunks ?? data?.failedTasks ?? 0);
  const canceled = Number(data?.canceledChunks ?? data?.canceledTasks ?? 0);
  const settled = completed + failed + canceled;
  return {
    total,
    completed,
    failed,
    canceled,
    settled,
    percent: total > 0 ? Math.round((settled / total) * 100) : 0,
  };
}

function jobNameFor(jobID) {
  return jobsCache.find((job) => job.id === jobID)?.name || jobID;
}

function defaultWorkerNote() {
  if (activeRun) {
    return `Local batch is running on ${jobNameFor(activeRun.jobId)} with ${activeRun.workerIds.length} browser workers.`;
  }
  return "Choose a job, tune the chunk size, then start a browser batch.";
}

function buildWorkerNote(data) {
  if (activeRun && data?.id !== activeRun.jobId) {
    return `Local batch is still running on ${jobNameFor(activeRun.jobId)}. You can inspect other jobs without interrupting it.`;
  }

  if (activeRun && data?.id === activeRun.jobId) {
    const stats = progressStats(data);
    return `${activeRun.workerIds.length} browser workers are processing ${data.name}. ${stats.settled} of ${stats.total} chunks have settled.`;
  }

  switch (normalizeState(data?.state)) {
    case "completed":
      return "Batch settled cleanly. Export the report or inspect chunk details.";
    case "running":
      return "This job is active. Switch views if needed; live sync will keep the board fresh.";
    case "attention":
    case "failed":
      return "Some chunks failed. Retry failed chunks after reviewing the board.";
    case "canceled":
      return "Unsettled chunks were canceled. Reset or rebuild if you want a fresh run.";
    case "queued":
      return "This job is ready. Start a browser batch when you want to consume the queue.";
    default:
      return defaultWorkerNote();
  }
}

function setWorkerNote(message = "") {
  workerLabelEl.textContent = message || defaultWorkerNote();
}

function showError(message = "") {
  if (!message) {
    errorBannerEl.style.display = "none";
    errorBannerEl.textContent = "";
    return;
  }
  errorBannerEl.style.display = "block";
  errorBannerEl.textContent = message;
}

function apiURL(path) {
  if (!apiKey) {
    return path;
  }
  const separator = path.includes("?") ? "&" : "?";
  return `${path}${separator}api_key=${encodeURIComponent(apiKey)}`;
}

async function apiFetch(path, options = {}) {
  const headers = new Headers(options.headers || {});
  if (apiKey) {
    headers.set("X-API-Key", apiKey);
  }
  return fetch(apiURL(path), { ...options, headers });
}

async function readError(response, fallback) {
  if (response.status === 401) {
    updateLiveSync("auth-error");
    return "API key rejected. Open Connection settings and apply a valid key.";
  }

  const payload = await response.json().catch(async () => {
    const text = await response.text().catch(() => "");
    return { error: text };
  });
  return payload?.error || fallback;
}

async function expectOK(response, fallback) {
  if (response.ok) {
    return response;
  }
  throw new Error(await readError(response, fallback));
}

async function fetchJSON(path, options = {}, fallback = "request failed") {
  const response = await apiFetch(path, options);
  await expectOK(response, fallback);
  return response.json();
}

function renderDraftState() {
  lastRenderedJob = null;
  selectedJobLabelEl.textContent = "Draft mode. Create a new job to persist this corpus.";
  updateBadge(heroStateEl, "idle", "Idle");
  updateBadge(overviewStateEl, "idle", "Draft");
  progressFillEl.style.width = "0%";
  progressValueEl.textContent = "0%";
  kpiChunksEl.textContent = "0 / 0";
  kpiChunkSizeEl.textContent = chunkSizeEl.value || "0";
  kpiWorkersEl.textContent = "0";
  kpiFailedEl.textContent = "0";
  kpiLinesEl.textContent = "0 / 0";
  kpiCharsEl.textContent = formatNumber(corpusInputEl.value.length);
  kpiFinishedEl.textContent = "Draft";
  taskSummaryEl.textContent = "0 chunks";
  taskBoardEl.innerHTML = `<div class="empty-state">Draft a corpus, then create a job to materialize chunk tiles here.</div>`;
  topWordsEl.innerHTML = `<div class="empty-state">Top words appear after at least one chunk completes.</div>`;
  statusEl.textContent = "draft mode";
  setWorkerNote(activeRun ? defaultWorkerNote() : "Drafting a new job. Fill the workspace and click Create job.");
}

function renderTopWords(words) {
  if (!words.length) {
    topWordsEl.innerHTML = `<div class="empty-state">No aggregated words yet. Run a batch to populate this panel.</div>`;
    return;
  }

  const counts = words.map((item) => item.count);
  const maxCount = Math.max(1, ...counts);
  topWordsEl.innerHTML = words
    .map(
      (item) => `
        <div class="bar-row">
          <span class="mono">${escapeHTML(item.word)}</span>
          <div class="bar"><span style="width:${(item.count / maxCount) * 100}%"></span></div>
          <span class="mono">${formatNumber(item.count)}</span>
        </div>
      `,
    )
    .join("");
}

function renderTaskBoard(tasks, attemptLimit = 3) {
  if (!tasks.length) {
    taskSummaryEl.textContent = "0 chunks";
    taskBoardEl.innerHTML = `<div class="empty-state">No chunks exist for this job yet.</div>`;
    return;
  }

  const counts = tasks.reduce((acc, task) => {
    const key = normalizeState(task.status);
    acc[key] = (acc[key] || 0) + 1;
    return acc;
  }, {});
  taskSummaryEl.textContent = `${tasks.length} chunks · ${counts.done || 0} done · ${counts.assigned || 0} assigned · ${counts.failed || 0} failed`;

  taskBoardEl.innerHTML = [...tasks]
    .sort((left, right) => left.chunkIndex - right.chunkIndex)
    .map((task) => {
      const worker = task.workerId ? `Worker ${escapeHTML(task.workerId)}` : "Unassigned";
      const attempts = Number(task.attempts || 0);
      return `
        <article class="task-pill">
          <header>
            <div>
              <h3>Chunk ${String(task.chunkIndex + 1).padStart(2, "0")}</h3>
              <div class="micro">${formatNumber(task.lineCount || 0)} lines</div>
            </div>
            <span class="state-badge ${stateTone(task.status)}">${escapeHTML(stateLabel(task.status))}</span>
          </header>
          <div class="micro">${worker}</div>
          <div class="micro">Attempts ${attempts}/${attemptLimit}</div>
          <div class="micro">Updated ${escapeHTML(formatRelativeTime(task.updatedAt))}</div>
        </article>
      `;
    })
    .join("");
}

function renderStatus(data) {
  lastRenderedJob = data;
  statusEl.textContent = JSON.stringify(data, null, 2);
  selectedJobLabelEl.textContent = `${data.name} · ${stateLabel(data.state)} · updated ${formatRelativeTime(data.updatedAt)}`;

  const stats = progressStats(data);
  kpiChunksEl.textContent = `${formatNumber(stats.completed)} / ${formatNumber(stats.total)}`;
  kpiChunkSizeEl.textContent = formatNumber(data?.chunkSize ?? 0);
  kpiWorkersEl.textContent = formatNumber(data?.registeredWorkers?.length ?? 0);
  kpiFailedEl.textContent = formatNumber(stats.failed);
  kpiLinesEl.textContent = `${formatNumber(data?.processedLines ?? 0)} / ${formatNumber(data?.totalLines ?? 0)}`;
  kpiCharsEl.textContent = formatNumber(data?.corpusCharacters ?? 0);
  kpiFinishedEl.textContent = stateLabel(data?.state ?? "idle");

  updateBadge(heroStateEl, data?.state ?? "idle", stateLabel(data?.state ?? "idle"));
  updateBadge(overviewStateEl, data?.state ?? "idle", stateLabel(data?.state ?? "idle"));
  progressFillEl.style.width = `${stats.percent}%`;
  progressValueEl.textContent = `${stats.percent}%`;
  setWorkerNote(buildWorkerNote(data));

  renderTaskBoard(data?.tasks ?? [], data?.maxAttempts ?? 3);
  renderTopWords(data?.topWords ?? []);
}

function renderJobsList(jobs) {
  if (!jobs.length) {
    jobsListEl.innerHTML = `<div class="empty-state">No jobs yet. Create one from the workspace.</div>`;
    return;
  }

  jobsListEl.innerHTML = jobs
    .map((job) => {
      const total = Number(job.totalTasks ?? 0);
      const completed = Number(job.completedTasks ?? 0);
      const failed = Number(job.failedTasks ?? 0);
      const canceled = Number(job.canceledTasks ?? 0);
      const settled = completed + failed + canceled;
      const percent = total > 0 ? Math.round((settled / total) * 100) : 0;
      const activeNote = activeRun?.jobId === job.id && running ? "Local batch running" : formatRelativeTime(job.updatedAt);
      return `
        <button class="job-card ${job.id === selectedJobId ? "active" : ""}" data-job-id="${escapeHTML(job.id)}">
          <div class="job-card-head">
            <div>
              <h3>${escapeHTML(job.name)}</h3>
              <div class="job-meta mono">${escapeHTML(job.id)}</div>
            </div>
            <span class="state-badge ${stateTone(job.state)}">${escapeHTML(stateLabel(job.state))}</span>
          </div>
          <div class="job-card-progress"><span style="width:${percent}%"></span></div>
          <div class="job-meta">${formatNumber(settled)} / ${formatNumber(total)} chunks settled · ${formatNumber(job.workers)} workers</div>
          <div class="job-meta">${escapeHTML(activeNote)} · created ${escapeHTML(formatTime(job.createdAt))}</div>
        </button>
      `;
    })
    .join("");

  jobsListEl.querySelectorAll("[data-job-id]").forEach((button) => {
    button.addEventListener("click", async () => {
      selectedJobId = button.dataset.jobId;
      showError("");
      await loadSelectedJob();
      renderJobsList(jobsCache);
      connectEventStream();
    });
  });
}

function renderWorkersList(workers) {
  workersCache = workers;
  const ordered = [...workers].sort((left, right) => {
    const leftOnline = left.status === "online" ? 1 : 0;
    const rightOnline = right.status === "online" ? 1 : 0;
    if (leftOnline !== rightOnline) {
      return rightOnline - leftOnline;
    }
    const leftBusy = left.currentJobId ? 1 : 0;
    const rightBusy = right.currentJobId ? 1 : 0;
    if (leftBusy !== rightBusy) {
      return rightBusy - leftBusy;
    }
    return new Date(right.lastSeenAt).getTime() - new Date(left.lastSeenAt).getTime();
  });

  const online = ordered.filter((worker) => worker.status === "online");
  const offline = ordered.filter((worker) => worker.status !== "online");
  const busy = ordered.filter((worker) => worker.currentJobId && worker.status === "online");

  workersOnlineEl.textContent = formatNumber(online.length);
  workersBusyEl.textContent = formatNumber(busy.length);
  workersOfflineEl.textContent = formatNumber(offline.length);

  const visible = showOfflineWorkersEl.checked ? ordered : ordered.filter((worker) => worker.status === "online");
  if (!visible.length) {
    workersListEl.innerHTML = `<div class="empty-state">No visible workers. Start a batch to register fresh browser workers.</div>`;
    return;
  }

  workersListEl.innerHTML = visible
    .map((worker) => {
      const currentJob = worker.currentJobId ? jobNameFor(worker.currentJobId) : "Idle";
      const chipState = worker.status === "online" ? (worker.currentJobId ? "running" : "queued") : "canceled";
      return `
        <article class="worker-row">
          <div class="worker-row-head">
            <div class="worker-row-main">
              <strong class="mono">${escapeHTML(worker.id)}</strong>
              <span class="micro">${escapeHTML(worker.kind)}</span>
            </div>
            <span class="status-chip ${stateTone(chipState)}">${worker.status === "online" ? "Online" : "Offline"}</span>
          </div>
          <div class="micro">Current job: ${escapeHTML(currentJob)}</div>
          <div class="micro">Tasks done: ${formatNumber(worker.tasksDone ?? 0)} · Rejected results: ${formatNumber(worker.resultsRejected ?? 0)} · Seen ${escapeHTML(formatRelativeTime(worker.lastSeenAt))}</div>
        </article>
      `;
    })
    .join("");
}

function jobSummaryFromDetail(detail) {
  return {
    id: detail.id,
    name: detail.name,
    chunkSize: detail.chunkSize,
    totalTasks: detail.totalChunks,
    completedTasks: detail.completedChunks,
    failedTasks: detail.failedChunks,
    canceledTasks: detail.canceledChunks,
    processedLines: detail.processedLines,
    totalLines: detail.totalLines,
    workers: detail.registeredWorkers?.length ?? 0,
    finished: detail.finished,
    state: detail.state,
    updatedAt: detail.updatedAt,
    createdAt: detail.createdAt,
  };
}

function mergeJobCache(detail) {
  if (!detail?.id) {
    return;
  }

  const summary = jobSummaryFromDetail(detail);
  const existingIndex = jobsCache.findIndex((job) => job.id === detail.id);
  if (existingIndex >= 0) {
    jobsCache[existingIndex] = { ...jobsCache[existingIndex], ...summary };
  } else {
    jobsCache = [summary, ...jobsCache];
  }
  renderJobsList(jobsCache);
}

function setUIAvailability() {
  const hasSelection = Boolean(selectedJobId);
  startButton.disabled = running || !hasSelection;
  resetButton.disabled = running || !hasSelection;
  applyConfigButton.disabled = running || !hasSelection;
  createJobButton.disabled = running;
  deleteJobButton.disabled = running || !hasSelection;
  cancelJobButton.disabled = running || !hasSelection;
  retryFailedButton.disabled = running || !hasSelection;
  newJobButton.disabled = running;
  workerCountSelect.disabled = running;
  downloadResultsButton.disabled = !hasSelection;
  startButton.textContent = running ? "Batch running..." : "Start batch";
}

function rejectPendingRuntimeJobs(runtime, error) {
  for (const pending of runtime.pending.values()) {
    clearTimeout(pending.timer);
    pending.reject(error);
  }
  runtime.pending.clear();
}

function createBrowserRuntime(workerId) {
  if (typeof Worker !== "function") {
    throw new Error("Dedicated Web Workers are unavailable in this browser.");
  }

  const runtime = {
    workerId,
    worker: new Worker("/browser-worker.js"),
    pending: new Map(),
    ready: false,
  };

  runtime.readyPromise = new Promise((resolve, reject) => {
    const readyTimer = setTimeout(() => {
      reject(new Error(`Browser worker ${workerId} did not start in time.`));
    }, 10000);

    runtime.worker.addEventListener("message", (event) => {
      const message = event.data || {};
      if (message.type === "ready") {
        runtime.ready = true;
        clearTimeout(readyTimer);
        resolve(runtime);
        return;
      }

      if (message.type === "result") {
        const pending = runtime.pending.get(message.id);
        if (!pending) {
          return;
        }
        clearTimeout(pending.timer);
        runtime.pending.delete(message.id);
        pending.resolve(message.result);
        return;
      }

      if (message.type === "error" || message.type === "runtime-error") {
        const error = new Error(message.error || `Browser worker ${workerId} failed.`);
        if (message.id && runtime.pending.has(message.id)) {
          const pending = runtime.pending.get(message.id);
          clearTimeout(pending.timer);
          runtime.pending.delete(message.id);
          pending.reject(error);
          return;
        }
        clearTimeout(readyTimer);
        rejectPendingRuntimeJobs(runtime, error);
        reject(error);
      }
    });

    runtime.worker.addEventListener("error", (event) => {
      const error = new Error(event.message || `Browser worker ${workerId} crashed.`);
      clearTimeout(readyTimer);
      rejectPendingRuntimeJobs(runtime, error);
      reject(error);
    });
  });

  return runtime;
}

function computeInBrowserRuntime(runtime, lines) {
  const id = `compute-${++runtimeRequestId}`;
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      runtime.pending.delete(id);
      reject(new Error(`Browser worker ${runtime.workerId} timed out while computing a chunk.`));
    }, 15000);

    runtime.pending.set(id, { resolve, reject, timer });
    runtime.worker.postMessage({
      type: "compute",
      id,
      lines,
    });
  });
}

function disposeBrowserRuntimes() {
  for (const runtime of browserRuntimes.values()) {
    rejectPendingRuntimeJobs(runtime, new Error("Browser worker runtime stopped."));
    runtime.worker.terminate();
  }
  browserRuntimes = new Map();
}

async function fetchJobs({ autoSelectFirst = true } = {}) {
  const data = await fetchJSON("/api/jobs", {}, "Failed to fetch jobs.");
  jobsCache = data.jobs ?? [];
  if (selectedJobId && !jobsCache.some((job) => job.id === selectedJobId)) {
    selectedJobId = jobsCache[0]?.id || null;
  }
  if (!selectedJobId && autoSelectFirst && jobsCache.length > 0) {
    selectedJobId = jobsCache[0].id;
  }
  renderJobsList(jobsCache);
  setUIAvailability();
  return jobsCache;
}

async function fetchWorkers() {
  const data = await fetchJSON("/api/workers", {}, "Failed to fetch workers.");
  renderWorkersList(data.workers ?? []);
  return data.workers ?? [];
}

async function fetchJob(jobId) {
  return fetchJSON(`/api/jobs/${jobId}`, {}, `Failed to fetch job ${jobId}.`);
}

async function fetchStatus(jobId = selectedJobId) {
  if (!jobId) {
    return null;
  }
  const data = await fetchJob(jobId);
  if (jobId === selectedJobId) {
    renderStatus(data);
  }
  return data;
}

async function loadSelectedJob() {
  if (!selectedJobId) {
    renderDraftState();
    setUIAvailability();
    return null;
  }

  const data = await fetchJob(selectedJobId);
  jobNameEl.value = data.name ?? "";
  corpusInputEl.value = data.rawText ?? "";
  chunkSizeEl.value = String(data.chunkSize ?? 3);
  renderStatus(data);
  setUIAvailability();
  return data;
}

function closeEventStream() {
  if (eventSource) {
    eventSource.close();
    eventSource = null;
  }
}

function connectEventStream() {
  closeEventStream();
  if (!selectedJobId) {
    updateLiveSync("disconnected");
    return;
  }

  updateLiveSync("connecting");
  eventSource = new EventSource(apiURL(`/api/jobs/${selectedJobId}/events`));
  eventSource.addEventListener("snapshot", (event) => {
    const payload = JSON.parse(event.data);
    if (payload?.job?.id) {
      mergeJobCache(payload.job);
      if (selectedJobId === payload.job.id) {
        renderStatus(payload.job);
      }
    }
    renderWorkersList(payload.workers ?? []);
    updateLiveSync("connected");
  });
  eventSource.addEventListener("error", () => {
    updateLiveSync(apiKey ? "reconnecting" : "reconnecting");
  });
}

async function workLoop(workerId, jobId) {
  while (running && activeRun?.jobId === jobId) {
    try {
      const heartbeatResponse = await apiFetch("/api/workers/heartbeat", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ workerId, jobId }),
      });
      await expectOK(heartbeatResponse, `Worker ${workerId} heartbeat failed.`);

      const taskResponse = await apiFetch(`/api/jobs/${jobId}/next-task?workerId=${encodeURIComponent(workerId)}`);
      await expectOK(taskResponse, `Worker ${workerId} could not fetch the next chunk.`);
      const jobData = await taskResponse.json();

      if (jobData.done) {
        return;
      }

      const task = jobData.task;
      if (!task) {
        await new Promise((resolve) => setTimeout(resolve, 250));
        continue;
      }

      const runtime = browserRuntimes.get(workerId);
      if (!runtime) {
        throw new Error(`Browser worker runtime ${workerId} is not available.`);
      }
      const wasmResult = await computeInBrowserRuntime(runtime, task.lines);
      const resultResponse = await apiFetch(`/api/jobs/${jobId}/result`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          taskId: task.id,
          chunkId: task.chunkIndex,
          workerId,
          ...wasmResult,
        }),
      });
      await expectOK(resultResponse, `Worker ${workerId} could not submit chunk ${task.chunkIndex + 1}.`);
      const updatedJob = await resultResponse.json();
      mergeJobCache(updatedJob);
      if (selectedJobId === jobId) {
        renderStatus(updatedJob);
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    } catch (error) {
      showError(error.message || `Worker ${workerId} stopped unexpectedly.`);
      return;
    }
  }
}

async function unregisterWorkers(workerIds) {
  await Promise.all(
    workerIds.map((workerId) =>
      apiFetch("/api/workers/unregister", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ workerId }),
      }).catch(() => null),
    ),
  );
}

function flushLocalWorkers() {
  const workerIds = activeRun?.workerIds?.length ? activeRun.workerIds : localWorkers;
  if (!workerIds.length || typeof navigator.sendBeacon !== "function") {
    return;
  }

  for (const workerId of workerIds) {
    const body = new Blob([JSON.stringify({ workerId })], { type: "application/json" });
    navigator.sendBeacon(apiURL("/api/workers/unregister"), body);
  }
}

function confirmAction(message) {
  return window.confirm(message);
}

async function runBatch() {
  if (running) {
    return;
  }
  if (!selectedJobId) {
    showError("Select or create a job first.");
    return;
  }

  if (typeof Worker !== "function") {
    showError("This browser does not support Dedicated Web Workers.");
    return;
  }

  const jobId = selectedJobId;
  const jobName = jobNameEl.value.trim() || jobNameFor(jobId);
  const workerCount = Number(workerCountSelect.value);
  const batchPrefix = `browser-${crypto.randomUUID().slice(0, 6)}`;

  running = true;
  showError("");
  localWorkers = Array.from({ length: workerCount }, (_, index) => `${batchPrefix}-w${index + 1}`);
  browserRuntimes = new Map(localWorkers.map((workerId) => [workerId, createBrowserRuntime(workerId)]));
  activeRun = { jobId, workerIds: [...localWorkers] };
  setUIAvailability();
  setWorkerNote(`Preparing ${workerCount} browser Web Workers for ${jobName}.`);

  try {
    await Promise.all([...browserRuntimes.values()].map((runtime) => runtime.readyPromise));
    await Promise.all(
      localWorkers.map((workerId) =>
        fetchJSON(
          "/api/workers/register",
          {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ workerId, kind: "browser-wasm", jobId }),
          },
          `Failed to register worker ${workerId}.`,
        ),
      ),
    );

    await fetchWorkers();
    const startingStatus = await fetchStatus(jobId);
    if (selectedJobId === jobId) {
      renderStatus(startingStatus);
    }
    setWorkerNote(`Running ${workerCount} browser Web Workers on ${jobName}. You can browse other jobs while this batch completes.`);

    await Promise.all(localWorkers.map((workerId) => workLoop(workerId, jobId)));

    const finalStatus = await fetchJob(jobId);
    mergeJobCache(finalStatus);
    await fetchJobs();
    await fetchWorkers();
    if (selectedJobId === jobId) {
      renderStatus(finalStatus);
    }
  } catch (error) {
    showError(error.message || `Batch startup failed for ${jobName}.`);
  } finally {
    await unregisterWorkers(localWorkers);
    await fetchWorkers().catch(() => {});
    running = false;
    activeRun = null;
    localWorkers = [];
    disposeBrowserRuntimes();
    setUIAvailability();
    if (!selectedJobId) {
      renderDraftState();
    } else if (lastRenderedJob) {
      setWorkerNote(buildWorkerNote(lastRenderedJob));
    } else {
      setWorkerNote();
    }
  }
}

startButton.addEventListener("click", runBatch);

resetButton.addEventListener("click", async () => {
  if (running || !selectedJobId) {
    return;
  }
  if (!confirmAction("Resetting progress will clear aggregated results and requeue every chunk. Continue?")) {
    return;
  }

  try {
    const data = await fetchJSON(`/api/jobs/${selectedJobId}/reset`, { method: "POST" }, "Failed to reset the current job.");
    showError("");
    mergeJobCache(data);
    renderStatus(data);
    await fetchJobs();
    await fetchWorkers();
    connectEventStream();
  } catch (error) {
    showError(error.message || "Failed to reset the current job.");
  } finally {
    setUIAvailability();
  }
});

applyConfigButton.addEventListener("click", async () => {
  if (running || !selectedJobId) {
    if (!selectedJobId) {
      showError("Select or create a job first.");
    }
    return;
  }
  if (!confirmAction("Rebuilding the current job will discard its progress and recreate every chunk. Continue?")) {
    return;
  }

  try {
    const data = await fetchJSON(
      `/api/jobs/${selectedJobId}`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          name: jobNameEl.value,
          rawText: corpusInputEl.value,
          chunkSize: Number(chunkSizeEl.value),
        }),
      },
      "Failed to rebuild the current job.",
    );
    showError("");
    mergeJobCache(data);
    renderStatus(data);
    await fetchJobs();
    await fetchWorkers();
    connectEventStream();
  } catch (error) {
    showError(error.message || "Failed to rebuild the current job.");
  } finally {
    setUIAvailability();
  }
});

createJobButton.addEventListener("click", async () => {
  if (running) {
    return;
  }

  try {
    const data = await fetchJSON(
      "/api/jobs",
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          name: jobNameEl.value,
          rawText: corpusInputEl.value,
          chunkSize: Number(chunkSizeEl.value),
        }),
      },
      "Failed to create a new job.",
    );
    showError("");
    selectedJobId = data.id;
    mergeJobCache(data);
    await fetchJobs();
    await fetchWorkers();
    await loadSelectedJob();
    connectEventStream();
  } catch (error) {
    showError(error.message || "Failed to create a new job.");
  } finally {
    setUIAvailability();
  }
});

deleteJobButton.addEventListener("click", async () => {
  if (running || !selectedJobId) {
    return;
  }
  if (!confirmAction("Delete this job permanently? This cannot be undone.")) {
    return;
  }

  const deletingId = selectedJobId;
  try {
    await fetchJSON(`/api/jobs/${deletingId}`, { method: "DELETE" }, "Failed to delete the current job.");
    showError("");
    selectedJobId = null;
    await fetchJobs();
    await fetchWorkers();
    if (jobsCache.length > 0) {
      selectedJobId = jobsCache[0].id;
      await loadSelectedJob();
      connectEventStream();
    } else {
      closeEventStream();
      renderDraftState();
      updateLiveSync("disconnected");
    }
  } catch (error) {
    showError(error.message || "Failed to delete the current job.");
    selectedJobId = deletingId;
  } finally {
    setUIAvailability();
  }
});

cancelJobButton.addEventListener("click", async () => {
  if (running || !selectedJobId) {
    return;
  }
  if (!confirmAction("Cancel every unsettled chunk in this job? Completed chunks will be preserved.")) {
    return;
  }

  try {
    const data = await fetchJSON(`/api/jobs/${selectedJobId}/cancel`, { method: "POST" }, "Failed to cancel unsettled chunks.");
    showError("");
    mergeJobCache(data);
    renderStatus(data);
    await fetchJobs();
    await fetchWorkers();
    connectEventStream();
  } catch (error) {
    showError(error.message || "Failed to cancel unsettled chunks.");
  } finally {
    setUIAvailability();
  }
});

retryFailedButton.addEventListener("click", async () => {
  if (running || !selectedJobId) {
    return;
  }

  try {
    const data = await fetchJSON(
      `/api/jobs/${selectedJobId}/retry-failed`,
      { method: "POST" },
      "Failed to retry failed chunks.",
    );
    showError("");
    mergeJobCache(data);
    renderStatus(data);
    await fetchJobs();
    await fetchWorkers();
    connectEventStream();
  } catch (error) {
    showError(error.message || "Failed to retry failed chunks.");
  } finally {
    setUIAvailability();
  }
});

newJobButton.addEventListener("click", () => {
  if (running) {
    return;
  }
  selectedJobId = null;
  jobNameEl.value = "";
  corpusInputEl.value = "";
  chunkSizeEl.value = "3";
  showError("");
  closeEventStream();
  updateLiveSync("disconnected");
  renderJobsList(jobsCache);
  renderDraftState();
  setUIAvailability();
});

refreshJobsButton.addEventListener("click", async () => {
  try {
    const draftMode = !selectedJobId;
    await fetchJobs({ autoSelectFirst: !draftMode });
    await fetchWorkers();
    if (selectedJobId) {
      await loadSelectedJob();
      connectEventStream();
    } else {
      renderDraftState();
    }
  } catch (error) {
    showError(error.message || "Failed to refresh.");
  }
});

saveApiKeyButton.addEventListener("click", async () => {
  apiKey = apiKeyEl.value.trim();
  if (apiKey) {
    localStorage.setItem("swarm-compute-api-key", apiKey);
  } else {
    localStorage.removeItem("swarm-compute-api-key");
  }
  showError("");

  try {
    await fetchJobs();
    await fetchWorkers();
    if (selectedJobId) {
      await loadSelectedJob();
      connectEventStream();
    } else {
      updateLiveSync("disconnected");
    }
  } catch (error) {
    showError(error.message || "Failed to refresh with the supplied API key.");
  }
});

downloadResultsButton.addEventListener("click", async () => {
  try {
    const data = await fetchStatus();
    if (!data) {
      return;
    }
    const exportPayload = {
      job: {
        id: data.id,
        name: data.name,
        state: data.state,
        chunkSize: data.chunkSize,
        totalChunks: data.totalChunks,
        completedChunks: data.completedChunks,
        failedChunks: data.failedChunks,
        canceledChunks: data.canceledChunks,
        processedLines: data.processedLines,
        totalLines: data.totalLines,
        updatedAt: data.updatedAt,
        createdAt: data.createdAt,
      },
      topWords: data.topWords,
      tasks: data.tasks,
      registeredWorkers: data.registeredWorkers,
    };

    const slug = (data.name || "job")
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, 40) || "job";

    const blob = new Blob([JSON.stringify(exportPayload, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `swarm-compute-${slug}.json`;
    anchor.click();
    URL.revokeObjectURL(url);
  } catch (error) {
    showError(error.message || "Failed to download the report.");
  }
});

showOfflineWorkersEl.addEventListener("change", () => {
  renderWorkersList(workersCache);
});

window.addEventListener("pagehide", flushLocalWorkers);

try {
  await fetchJobs();
  await fetchWorkers();
  if (selectedJobId) {
    const initialStatus = await loadSelectedJob();
    connectEventStream();
    setWorkerNote(buildWorkerNote(initialStatus));
  } else {
    renderDraftState();
    updateLiveSync("disconnected");
  }
} catch (error) {
  showError(error.message || "Initial load failed.");
  renderDraftState();
  updateLiveSync(apiKey ? "auth-error" : "disconnected");
}

heartbeatTimer = setInterval(() => {
  fetchWorkers().catch(() => {});
}, 5000);
