import { readFile } from "node:fs/promises";
import { canonicalJson, domainHash } from "../src/canonical.mjs";
import { rederiveMeasurements, validateRaw } from "../src/benchmark/metrics.mjs";
import { benchmarkDomain } from "../src/benchmark/workload.mjs";

const [targetText, ...paths] = process.argv.slice(2);
const target = Number(targetText);
if (!Number.isSafeInteger(target) || target < 1 || target > 100_000_000 || paths.length < 2 || paths.length > 8) {
  throw new Error("Usage: node scripts/model-runtime-capacity.mjs TARGET_TASKS RUN_JSON RUN_JSON [RUN_JSON...]");
}
const observations = [];
let sourceCommit;
let buildRoot;
let baselineShape;
for (const path of paths) {
  const bytes = await readFile(path, "utf8");
  const { artifact_root, ...payload } = JSON.parse(bytes);
  if (domainHash(benchmarkDomain, payload) !== artifact_root) throw new Error("INVALID_BENCHMARK_ROOT");
  validateRaw(payload);
  const observed = rederiveMeasurements(payload);
  const { workload } = payload;
  const commit = payload.build.source_commit;
  const build = payload.build.build_root;
  if (payload.build.source_clean !== true || !/^[a-f0-9]{40}$/.test(commit) || !/^sha256:[a-f0-9]{64}$/.test(build)) throw new Error("MISSING_SOURCE_BUILD_PIN");
  sourceCommit ??= commit;
  buildRoot ??= build;
  if (sourceCommit !== commit || buildRoot !== build) throw new Error("BENCHMARK_BUILD_MISMATCH");
  const baseline = workload.hot_fraction === 0 && !workload.kill_worker && workload.offered_rate === 0;
  if (baseline) {
    const shape = canonicalJson([workload.workers, workload.sessions, workload.queue_capacity, workload.task_iterations]);
    baselineShape ??= shape;
    if (baselineShape !== shape) throw new Error("BASELINE_WORKLOAD_SHAPE_MISMATCH");
  }
  observations.push({
    claim_label: "[EXP]", artifact_root, baseline,
    synthetic_index_entries: observed.logical_identities_indexed,
    completed_tasks: observed.completed_tasks,
    elapsed_seconds: observed.execution_seconds,
    average_tasks_per_second: observed.completed_tasks_per_second,
    minimum_full_second_tasks: observed.minimum_full_second_completions,
    schedule_to_complete_p95_us: observed.latency_us.scheduled_offer_to_completion.p95,
    queue_peak: observed.queue.peak_depth,
    queue_full_admissions: observed.queue.admissions_filling_queue,
    hottest_local_bucket_fraction: Math.max(...observed.local_modulo_bucket_completions) / observed.completed_tasks,
    controller_rss_bytes: observed.resource_usage.controller_peak_rss_bytes,
    workload_concurrency: workload.workers,
    offered_rate: workload.offered_rate,
    traffic: workload.traffic,
    hot_fraction: workload.hot_fraction
  });
}
const baselines = observations.filter((obs) => obs.baseline)
  .sort((a, b) => a.completed_tasks - b.completed_tasks);
if (baselines.length < 2 || new Set(baselines.map((run) => run.artifact_root)).size !== baselines.length) {
  throw new Error("AT_LEAST_TWO_DISTINCT_COMPARABLE_BASELINES_REQUIRED");
}
const anchors = baselines.slice(-2);
const rates = anchors.map((obs) => obs.average_tasks_per_second);
const low = Math.min(...rates);
const high = Math.max(...rates);
const slots = anchors[0].workload_concurrency;
const hypotheticalRtt = [20, 80, 180];
const syntheticHourlyPrices = [0.25, 0.5, 1];
const report = {
  artifact_type: "RuntimeCapacitySensitivity", artifact_version: "1.0.0",
  claim_label: "[A]", evidence_class: "PROJECTION_FROM_SINGLE_HOST_EXPERIMENT",
  source_commit: sourceCommit, build_root: buildRoot, observations,
  highest_observed_completed_tasks: Math.max(...baselines.map((obs) => obs.completed_tasks)),
  measured_capacity_ceiling: null, billed_usd: null, cross_region_rtt_ms_observed: null,
  projection: {
    claim_label: "[A]", target_tasks: target,
    comparable_run_roots: anchors.map((obs) => obs.artifact_root),
    observed_rate_range_per_second: [low, high],
    estimated_drain_seconds: [target / high, target / low],
    compute_cost_scenarios: syntheticHourlyPrices.map((price) => ({
      claim_label: "[A]", assumed_usd_per_host_hour: price,
      estimated_usd_per_million_tasks: [price * 1_000_000 / high / 3600, price * 1_000_000 / low / 3600]
    })),
    serial_rtt_scenarios: hypotheticalRtt.flatMap((ms) => [1, 2].map((roundTrips) => ({
      claim_label: "[A]", assumed_rtt_ms: ms, serial_round_trips_per_task: roundTrips,
      estimated_rate_with_fixed_concurrency: slots / (slots / low + roundTrips * ms / 1000)
    }))),
    assumptions: [
      "Largest two comparable runs bound an observed range, which is not a statistical confidence interval.",
      "Fixed work, worker count, identity access pattern and host contention for drain and compute cost estimates.",
      "Single-host IPC benchmark omits storage, TLS, replicated writes, network egress and idle/standby costs.",
      "RTT sensitivity adds serialized round trips to estimated per-slot service time and assumes no additional parallelism.",
      "Hot/tidal observations characterize generated local bucket skew only; regional traffic and costs remain unmeasured."
    ]
  },
  planetary_live_scale_proved: false, protocol_finality_proved: false, asset_execution_enabled: false
};
process.stdout.write(canonicalJson({
  ...report, model_root: domainHash("lifepp:lab:runtime-capacity-model:v1", report)
}));
