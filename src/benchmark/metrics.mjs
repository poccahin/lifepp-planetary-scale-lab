import { domainHash } from "../canonical.mjs";
import { offerOffsetUs, subjectId, subjectNumber, taskDigest, validateWorkload, workloadDomain } from "./workload.mjs";

function demand(condition, message) {
  if (!condition) throw new Error(`Invalid local benchmark evidence: ${message}`);
}

const integer = (value, minimum = 0) => Number.isSafeInteger(value) && value >= minimum;

function peakOverlap(samples, startField, groupField) {
  const edges = samples.flatMap((row) => [[row[startField], 1, row[groupField]], [row.completed_at_us, -1, row[groupField]]]);
  edges.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const active = new Set();
  let peak = 0;
  for (const [, delta, group] of edges) {
    if (delta === 1) {
      demand(!active.has(group), `${groupField} processed two tasks concurrently`);
      active.add(group);
      peak = Math.max(peak, active.size);
    } else {
      demand(active.delete(group), `${groupField} completed before dispatch`);
    }
  }
  return peak;
}

const resourceKeys = ["user_cpu_us", "system_cpu_us", "peak_rss_bytes", "fs_read_count", "fs_write_count"];
const validResources = (row) => row && resourceKeys.every((field) => integer(row[field]));

export function validateRaw({ workload, raw, time }) {
  validateWorkload(workload);
  const start = time?.workload_started_at_us;
  const finish = time?.workload_finished_at_us;
  demand(time?.claim_label === "[EXP]" && time.monotonic_clock === "process.hrtime.bigint"
    && Number.isFinite(Date.parse(time.started_at)) && Number.isFinite(Date.parse(time.ended_at))
    && Date.parse(time.ended_at) >= Date.parse(time.started_at)
    && integer(start) && integer(finish, start + 1) && finish <= workload.timeout_seconds * 1_000_000, "run timing");
  demand(raw?.index?.entries === workload.logical_identities && integer(raw.index.started_at_us)
    && integer(raw.index.finished_at_us, raw.index.started_at_us) && raw.index.finished_at_us <= start
    && integer(raw.index.heap_before_bytes) && integer(raw.index.heap_after_bytes), "index observations");
  demand(Array.isArray(raw.tasks) && raw.tasks.length === workload.tasks, "task completions do not match the requested workload");
  const nWorkers = workload.workers + Number(workload.kill_worker);
  demand(Array.isArray(raw.worker_events) && raw.worker_events.length === nWorkers * 2, "worker lifecycle observations");
  const ready = new Map();
  const exit = new Map();
  for (const event of raw.worker_events) {
    demand(integer(event.worker) && event.worker < nWorkers && integer(event.pid, 1) && integer(event.at_us), "worker event");
    if (event.type === "ready") {
      demand(!ready.has(event.worker), "repeated worker start");
      ready.set(event.worker, event);
    } else {
      const launch = ready.get(event.worker);
      demand(event.type === "exit" && launch?.pid === event.pid && event.at_us >= launch.at_us && !exit.has(event.worker)
        && (event.planned_crash ? event.signal === "SIGKILL" && event.code === null : event.signal === null && event.code === 0), "worker exit");
      exit.set(event.worker, event);
    }
  }
  demand(ready.size === nWorkers && exit.size === nWorkers, "worker starts and exits must be paired");
  const crashes = [...exit.values()].filter((event) => event.planned_crash);
  demand(crashes.length === Number(workload.kill_worker), "unexpected crash count");
  demand(Array.isArray(raw.worker_resources) && raw.worker_resources.length === workload.workers
    && new Set(raw.worker_resources.map((row) => row.worker)).size === workload.workers
    && raw.worker_resources.every((row) => exit.get(row.worker)?.planned_crash === false && validResources(row)), "worker resource counters");
  demand(validResources(raw.controller_resources?.before) && validResources(raw.controller_resources?.after)
    && resourceKeys.every((field) => raw.controller_resources.after[field] >= raw.controller_resources.before[field]), "controller resource counters");
  const seen = new Set();
  let lastCompletion = start;
  for (const row of raw.tasks) {
    demand(integer(row.task) && row.task < workload.tasks && !seen.has(row.task), "task IDs must complete exactly once");
    seen.add(row.task);
    const launch = ready.get(row.worker);
    const termination = exit.get(row.worker);
    demand(launch && termination && !termination.planned_crash && row.dispatched_at_us >= launch.at_us
      && row.completed_at_us <= termination.at_us, "worker availability during task");
    demand(row.subject === subjectId(subjectNumber(row.task, workload)) && row.session === row.task % workload.sessions,
      "task assigned to an unexpected synthetic subject or session");
    demand(row.offered_at_us === start + offerOffsetUs(row.task, workload) && integer(row.enqueued_at_us, row.offered_at_us)
      && integer(row.first_dispatched_at_us, row.enqueued_at_us) && integer(row.dispatched_at_us, row.first_dispatched_at_us)
      && integer(row.completed_at_us, Math.max(row.dispatched_at_us + 1, lastCompletion)) && row.completed_at_us <= finish
      && integer(row.worker_execution_us) && row.worker_execution_us <= row.completed_at_us - row.dispatched_at_us,
      "non-monotonic or inconsistent task timing");
    lastCompletion = row.completed_at_us;
    demand(integer(row.queue_depth_at_enqueue, 1) && row.queue_depth_at_enqueue <= workload.queue_capacity, "queue budget");
    demand(integer(row.sent_payload_bytes, 1) && integer(row.received_payload_bytes, 1), "IPC payload counters");
    if (row.task === 0 && workload.kill_worker) {
      const [crash] = crashes;
      demand(row.crashed_worker === crash.worker && row.first_dispatched_at_us >= ready.get(crash.worker).at_us
        && crash.at_us >= row.first_dispatched_at_us && launch.at_us >= crash.at_us, "missing crash and replacement chain");
    } else {
      demand(row.crashed_worker === null && row.first_dispatched_at_us === row.dispatched_at_us, "unexpected retry");
    }
    demand(row.result_digest === taskDigest(row.task, row.subject, workload.task_iterations), "task result mismatch");
  }
  demand(peakOverlap(raw.tasks, "first_dispatched_at_us", "session") <= Math.min(workload.sessions, workload.workers), "session budget");
  demand(peakOverlap(raw.tasks, "dispatched_at_us", "worker") <= workload.workers, "worker concurrency budget");
  return {
    claim_label: "[EXP]",
    passed: true,
    checks: {
      completed_exactly_once: true,
      results_recomputed: true,
      bounded_queue: true,
      bounded_sessions: true,
      local_process_failure_recovered: workload.kill_worker ? true : null
    }
  };
}

function quantiles(samples) {
  samples.sort((a, b) => a - b);
  const nearestRank = (percentile) => samples[Math.ceil(percentile * samples.length) - 1];
  return { p50: nearestRank(0.50), p95: nearestRank(0.95), p99: nearestRank(0.99), maximum: samples.at(-1) };
}

export function rederiveMeasurements({ workload, raw, time }) {
  const rows = raw.tasks;
  const start = time.workload_started_at_us;
  const elapsed = time.workload_finished_at_us - start;
  const executionSeconds = elapsed / 1_000_000;
  const before = raw.controller_resources.before;
  const after = raw.controller_resources.after;
  const workers = raw.worker_resources;
  const sum = (collection, field) => collection.reduce((total, entry) => total + entry[field], 0);
  const windowCount = Math.ceil(elapsed / 1_000_000);
  const windows = Array.from({ length: windowCount }, (_, index) => ({ index, duration_us: Math.min(elapsed - index * 1_000_000, 1_000_000), completions: 0 }));
  const shardLoads = Array(64).fill(0);
  let queuePeak = 0;
  let fullObservations = 0;
  for (const row of rows) {
    const window = Math.min(Math.floor((row.completed_at_us - start) / 1_000_000), windowCount - 1);
    windows[window].completions++;
    shardLoads[subjectNumber(row.task, workload) % shardLoads.length]++;
    queuePeak = Math.max(queuePeak, row.queue_depth_at_enqueue);
    if (row.queue_depth_at_enqueue === workload.queue_capacity) fullObservations++;
  }
  const fullWindows = windows.filter((window) => window.duration_us === 1_000_000);
  const estimate = workload.host_hourly_usd_assumption === null ? null : workload.host_hourly_usd_assumption * executionSeconds / 3600;
  return {
    claim_label: "[EXP]",
    logical_identities_indexed: raw.index.entries,
    distinct_synthetic_subjects_exercised: new Set(rows.map((row) => row.subject)).size,
    real_online_subjects_observed: 0,
    completed_tasks: rows.length,
    attempts: rows.length + rows.filter((row) => row.crashed_worker !== null).length,
    peak_concurrent_sessions: peakOverlap(rows, "first_dispatched_at_us", "session"),
    peak_concurrent_worker_tasks: peakOverlap(rows, "dispatched_at_us", "worker"),
    worker_processes_started: raw.worker_events.filter((event) => event.type === "ready").length,
    execution_seconds: executionSeconds,
    completed_tasks_per_second: rows.length / executionSeconds,
    completion_windows: windows,
    minimum_full_second_completions: fullWindows.length ? Math.min(...fullWindows.map((window) => window.completions)) : null,
    latency_us: {
      scheduled_offer_to_completion: quantiles(rows.map((row) => row.completed_at_us - row.offered_at_us)),
      offer_to_admission: quantiles(rows.map((row) => row.enqueued_at_us - row.offered_at_us)),
      queue_wait: quantiles(rows.map((row) => row.first_dispatched_at_us - row.enqueued_at_us)),
      dispatched_to_completion: quantiles(rows.map((row) => row.completed_at_us - row.dispatched_at_us)),
      worker_execution: quantiles(rows.map((row) => row.worker_execution_us))
    },
    queue: { peak_depth: queuePeak, admissions_filling_queue: fullObservations },
    local_modulo_bucket_completions: shardLoads,
    resource_usage: {
      controller_cpu_us: after.user_cpu_us + after.system_cpu_us - before.user_cpu_us - before.system_cpu_us,
      surviving_worker_lifetime_cpu_us: sum(workers, "user_cpu_us") + sum(workers, "system_cpu_us"),
      killed_worker_cpu_us: null,
      controller_peak_rss_bytes: after.peak_rss_bytes,
      surviving_worker_individual_peak_rss_bytes: workers.map((row) => ({ worker: row.worker, bytes: row.peak_rss_bytes })),
      kernel_process_fs_read_count: after.fs_read_count - before.fs_read_count + sum(workers, "fs_read_count"),
      kernel_process_fs_write_count: after.fs_write_count - before.fs_write_count + sum(workers, "fs_write_count"),
      disk_bytes: null,
      gpu: null
    },
    ipc: {
      transport: "anonymous_node_child_process_ipc",
      task_payload_bytes_sent: sum(rows, "sent_payload_bytes"),
      task_payload_bytes_received: sum(rows, "received_payload_bytes"),
      network_bandwidth_bytes_per_second: null,
      cross_node_latency_us: null
    },
    cost: {
      claim_label: "[A]",
      billed_usd: null,
      assumed_compute_host_hourly_usd: workload.host_hourly_usd_assumption,
      estimated_compute_usd: estimate,
      estimated_compute_usd_per_completed_task: estimate === null ? null : estimate / rows.length
    }
  };
}

export function benchmarkWorkloadRoot(workload) {
  return domainHash(workloadDomain, validateWorkload(workload));
}
