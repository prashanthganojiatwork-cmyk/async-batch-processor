// Async Batch Processor - Web UI
//
// Plain vanilla JS SPA (no framework, no build step). Talks to the FastAPI
// backend endpoints defined in app/routers/jobs.py:
//   POST   /jobs                -> submit a new job
//   GET    /jobs                -> list all jobs
//   GET    /jobs/{id}/status    -> poll job progress
//   GET    /jobs/{id}/download  -> fetch the final structured report

const POLL_INTERVAL_MS = 3000;
const TERMINAL_STATUSES = new Set(["completed", "failed"]);

// job_id -> setInterval handle, so we can stop polling once a job finishes.
const activePollers = new Map();

const form = document.getElementById("job-form");
const filePathInput = document.getElementById("file_path");
const callbackUrlInput = document.getElementById("callback_url");
const submitBtn = document.getElementById("submit-btn");
const submitMessage = document.getElementById("submit-message");
const jobsMessage = document.getElementById("jobs-message");
const jobsTbody = document.getElementById("jobs-tbody");
const jobsEmpty = document.getElementById("jobs-empty");
const refreshBtn = document.getElementById("refresh-btn");

init();

function init() {
  form.addEventListener("submit", handleSubmit);
  refreshBtn.addEventListener("click", () => loadJobs());
  loadJobs();
}

// ---------------------------------------------------------------------------
// Messaging helpers
// ---------------------------------------------------------------------------

function showMessage(el, text, kind) {
  el.textContent = text;
  el.className = `message visible ${kind}`;
}

function clearMessage(el) {
  el.textContent = "";
  el.className = "message";
}

async function extractErrorDetail(response) {
  try {
    const body = await response.json();
    if (body && typeof body.detail === "string") {
      return body.detail;
    }
    return JSON.stringify(body.detail ?? body);
  } catch {
    return `HTTP ${response.status}`;
  }
}

// ---------------------------------------------------------------------------
// Job submission
// ---------------------------------------------------------------------------

async function handleSubmit(event) {
  event.preventDefault();
  clearMessage(submitMessage);

  const filePath = filePathInput.value.trim();
  const callbackUrl = callbackUrlInput.value.trim();

  if (!filePath) {
    showMessage(submitMessage, "File path is required.", "error");
    return;
  }
  if (filePath.length > 1024) {
    showMessage(submitMessage, "File path must be 1024 characters or fewer.", "error");
    return;
  }

  const payload = { file_path: filePath };
  if (callbackUrl) {
    payload.callback_url = callbackUrl;
  }

  submitBtn.disabled = true;
  try {
    const response = await fetch("/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });

    if (!response.ok) {
      const detail = await extractErrorDetail(response);
      // Entered form data is intentionally left untouched on failure.
      showMessage(submitMessage, `Job submission failed: ${detail}`, "error");
      return;
    }

    const data = await response.json();
    showMessage(submitMessage, `Job submitted successfully. Job ID: ${data.job_id}`, "success");

    // Only clear the form after a confirmed success.
    form.reset();

    // Immediately reflect the new job in the list and start polling it.
    upsertJobRow({
      job_id: data.job_id,
      status: data.status,
      total: 0,
      completed: 0,
      failed: 0,
      pending: 0,
      created_at: new Date().toISOString(),
      completed_at: null,
    });
    startPolling(data.job_id);
  } catch (err) {
    // Network error - preserve form data, show error.
    showMessage(submitMessage, `Network error: ${err.message}`, "error");
  } finally {
    submitBtn.disabled = false;
  }
}

// ---------------------------------------------------------------------------
// Job list loading
// ---------------------------------------------------------------------------

async function loadJobs() {
  clearMessage(jobsMessage);
  try {
    const response = await fetch("/jobs");
    if (!response.ok) {
      const detail = await extractErrorDetail(response);
      showMessage(jobsMessage, `Failed to load jobs: ${detail}`, "error");
      return;
    }

    const jobs = await response.json();
    jobsTbody.innerHTML = "";
    jobs.forEach((job) => {
      upsertJobRow(job);
      if (!TERMINAL_STATUSES.has(job.status)) {
        startPolling(job.job_id);
      }
    });
    updateEmptyState();
  } catch (err) {
    showMessage(jobsMessage, `Network error: ${err.message}`, "error");
  }
}

function updateEmptyState() {
  jobsEmpty.hidden = jobsTbody.children.length > 0;
}

// ---------------------------------------------------------------------------
// Row rendering
// ---------------------------------------------------------------------------

function upsertJobRow(job) {
  let row = document.getElementById(`job-row-${job.job_id}`);
  if (!row) {
    row = document.createElement("tr");
    row.id = `job-row-${job.job_id}`;
    jobsTbody.appendChild(row);
  }

  row.innerHTML = `
    <td class="job-id">${escapeHtml(job.job_id)}</td>
    <td>${statusBadge(job.status)}</td>
    <td class="progress-text">${formatProgress(job)}</td>
    <td>${formatDate(job.created_at)}</td>
    <td>${actionsCell(job)}</td>
  `;

  const downloadBtn = row.querySelector(".download-link");
  if (downloadBtn) {
    downloadBtn.addEventListener("click", (evt) => {
      evt.preventDefault();
      downloadJob(job.job_id);
    });
  }

  updateEmptyState();
}

function statusBadge(status) {
  return `<span class="status-badge ${escapeHtml(status)}">${escapeHtml(status)}</span>`;
}

function formatProgress(job) {
  const total = job.total ?? 0;
  const completed = job.completed ?? 0;
  const failed = job.failed ?? 0;
  const pending = job.pending ?? Math.max(total - completed - failed, 0);
  return `${completed} completed / ${failed} failed / ${pending} pending / ${total} total`;
}

function formatDate(value) {
  if (!value) return "-";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}

function actionsCell(job) {
  if (TERMINAL_STATUSES.has(job.status)) {
    return `<a href="#" class="download-link" data-job-id="${escapeHtml(job.job_id)}">Download</a>`;
  }
  return `<span class="progress-text">Polling…</span>`;
}

function escapeHtml(value) {
  const div = document.createElement("div");
  div.textContent = String(value);
  return div.innerHTML;
}

// ---------------------------------------------------------------------------
// Status polling
// ---------------------------------------------------------------------------

function startPolling(jobId) {
  if (activePollers.has(jobId)) {
    return; // already polling
  }

  const handle = setInterval(() => pollJobStatus(jobId), POLL_INTERVAL_MS);
  activePollers.set(jobId, handle);

  // Kick off an immediate poll too, rather than waiting a full interval.
  pollJobStatus(jobId);
}

function stopPolling(jobId) {
  const handle = activePollers.get(jobId);
  if (handle) {
    clearInterval(handle);
    activePollers.delete(jobId);
  }
}

async function pollJobStatus(jobId) {
  try {
    const response = await fetch(`/jobs/${jobId}/status`);
    if (!response.ok) {
      const detail = await extractErrorDetail(response);
      showMessage(jobsMessage, `Status update failed for ${jobId}: ${detail}`, "error");
      stopPolling(jobId);
      return;
    }

    const job = await response.json();
    upsertJobRow(job);

    if (TERMINAL_STATUSES.has(job.status)) {
      stopPolling(jobId);
    }
  } catch (err) {
    showMessage(jobsMessage, `Network error while polling ${jobId}: ${err.message}`, "error");
  }
}

// ---------------------------------------------------------------------------
// Download
// ---------------------------------------------------------------------------

async function downloadJob(jobId) {
  clearMessage(jobsMessage);
  try {
    const response = await fetch(`/jobs/${jobId}/download`);
    if (!response.ok) {
      const detail = await extractErrorDetail(response);
      showMessage(jobsMessage, `Download failed for ${jobId}: ${detail}`, "error");
      return;
    }

    const report = await response.json();
    const blob = new Blob([JSON.stringify(report, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);

    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `${jobId}.json`;
    document.body.appendChild(anchor);
    anchor.click();
    document.body.removeChild(anchor);
    URL.revokeObjectURL(url);
  } catch (err) {
    showMessage(jobsMessage, `Network error while downloading ${jobId}: ${err.message}`, "error");
  }
}
