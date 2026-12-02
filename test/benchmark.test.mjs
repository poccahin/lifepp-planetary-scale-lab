import { test } from "node:test";
import assert from "node:assert/strict";
import { rederiveMeasurements, validateRaw } from "../src/benchmark/metrics.mjs";
import { runLocalWorkload } from "../src/benchmark/pool.mjs";
import { defaultWorkload, validateWorkload } from "../src/benchmark/workload.mjs";

test("bounded local benchmark observes work and retries an actual crashed child", { timeout: 15_000 }, async () => {
  const workload = { ...defaultWorkload, tasks: 20, workers: 2, sessions: 1, queue_capacity: 3, kill_worker: true };
  const result = await runLocalWorkload(workload);
  const { raw } = result;
  const input = { workload, ...result };
  const verdict = validateRaw(input);
  const metrics = rederiveMeasurements(input);
  assert.equal(verdict.checks.local_process_failure_recovered, true);
  assert.equal(raw.worker_events.find((event) => event.planned_crash).signal, "SIGKILL");
  assert.equal(metrics.completed_tasks, 20);
  assert.equal(metrics.attempts, 21);
  assert.equal(metrics.worker_processes_started, 3);
  assert.equal(metrics.distinct_synthetic_subjects_exercised, 20);
  assert.equal(metrics.peak_concurrent_sessions, 1);
  assert.equal(metrics.queue.peak_depth, 3);
  assert.ok(metrics.execution_seconds > 0);
  assert.ok(metrics.ipc.task_payload_bytes_received > 0);
  assert.equal(metrics.ipc.cross_node_latency_us, null);
  assert.throws(() => validateRaw({ ...input, raw: { ...raw, tasks: [{ ...raw.tasks[0], result_digest: "invalid" }, ...raw.tasks.slice(1)] } }), /task result mismatch/);
});

test("local workloads enforce bounded resources before starting processes", () => {
  assert.throws(() => validateWorkload({ ...defaultWorkload, tasks: 200_001 }), /tasks/);
  assert.throws(() => validateWorkload({ ...defaultWorkload, task_iterations: 100_000, tasks: 100_000 }), /CPU iteration budget/);
  assert.throws(() => validateWorkload({ ...defaultWorkload, traffic: "tidal" }), /explicit offered rate/);
});
