import { readFile, link, mkdtemp, rm, statfs, writeFile } from "node:fs/promises";
import { availableParallelism, cpus, release, totalmem } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { canonicalJson, domainHash } from "../src/canonical.mjs";
import { captureBuild } from "../src/evidence/build.mjs";
import { benchmarkWorkloadRoot, rederiveMeasurements, validateRaw } from "../src/benchmark/metrics.mjs";
import { runLocalWorkload } from "../src/benchmark/pool.mjs";
import { benchmarkDomain, defaultWorkload, validateWorkload } from "../src/benchmark/workload.mjs";

const cliOptions = {
  "--identities": "logical_identities",
  "--tasks": "tasks",
  "--workers": "workers",
  "--sessions": "sessions",
  "--queue-capacity": "queue_capacity",
  "--task-iterations": "task_iterations",
  "--hot-fraction": "hot_fraction",
  "--offered-rate": "offered_rate",
  "--traffic": "traffic",
  "--timeout-seconds": "timeout_seconds",
  "--host-hourly-usd": "host_hourly_usd_assumption"
};

function parse(args) {
  const workload = { ...defaultWorkload };
  const seen = new Set();
  let output;
  for (let index = 0; index < args.length; index++) {
    const name = args[index];
    if (seen.has(name)) throw new Error(`Repeated option: ${name}`);
    seen.add(name);
    if (name === "--kill-worker") {
      workload.kill_worker = true;
      continue;
    }
    if (name !== "--output" && !Object.hasOwn(cliOptions, name)) throw new Error(`Unknown option: ${name}`);
    const value = args[++index];
    if (!value || value.startsWith("--")) throw new Error(`Missing value for ${name}`);
    if (name === "--output") {
      output = resolve(value);
    } else {
      const field = cliOptions[name];
      workload[field] = field === "traffic" ? value : Number(value);
    }
  }
  if (!output) throw new Error("Provide --output with a new file path outside the checkout");
  return { output, workload: validateWorkload(workload) };
}

async function readOptional(path) {
  try {
    return (await readFile(path, "utf8")).trim();
  } catch (error) {
    if (error.code === "ENOENT" || error.code === "ENOTDIR" || error.code === "EACCES") return null;
    throw error;
  }
}

async function hostSnapshot(output) {
  const [filesystem, cpuLimit, memoryLimit] = await Promise.all([
    statfs(dirname(output)), readOptional("/sys/fs/cgroup/cpu.max"), readOptional("/sys/fs/cgroup/memory.max")
  ]);
  return {
    claim_label: "[EXP]",
    execution_scope: "SINGLE_HOST_LOCAL_CHILD_PROCESSES",
    platform: process.platform,
    architecture: process.arch,
    kernel_release: release(),
    logical_cpu_count: cpus().length,
    available_parallelism: availableParallelism(),
    total_host_memory_bytes: totalmem(),
    cgroup_v2_cpu_limit: cpuLimit,
    cgroup_v2_memory_limit_bytes: memoryLimit,
    output_filesystem_available_bytes: filesystem.bavail * filesystem.bsize
  };
}

async function writeNewArtifact(output, artifact) {
  const temporary = await mkdtemp(join(dirname(output), ".lifepp-benchmark-"));
  try {
    const candidate = join(temporary, "artifact.json");
    await writeFile(candidate, canonicalJson(artifact), { mode: 0o600 });
    await link(candidate, output);
  } finally {
    await rm(temporary, { recursive: true, force: true });
  }
}

async function main() {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") {
    console.log("Usage: node scripts/benchmark.mjs --output path [--identities N] [--tasks N] [--workers N] [--sessions N] [--queue-capacity N] [--task-iterations N] [--offered-rate N] [--traffic steady|tidal] [--hot-fraction FRACTION] [--kill-worker] [--timeout-seconds N] [--host-hourly-usd USD]");
    return;
  }
  const { output, workload } = parse(args);
  const repoDir = fileURLToPath(new URL("../", import.meta.url));
  const build = captureBuild({ repoDir });
  const host = await hostSnapshot(output);
  const { time, raw } = await runLocalWorkload(workload);
  const acceptance = validateRaw({ workload, time, raw });
  const measurements = rederiveMeasurements({ workload, time, raw });
  if (build.build_root !== captureBuild({ repoDir }).build_root) throw new Error("Build identity changed during the run");
  const payload = {
    artifact_type: "LifeppLocalBenchmark",
    artifact_version: "1.0.0",
    claim_label: "[EXP]",
    evidence_class: "MEASURED_SINGLE_HOST_EXPERIMENT",
    build,
    host,
    time,
    workload,
    workload_root: benchmarkWorkloadRoot(workload),
    raw,
    measurements,
    acceptance,
    authority: {
      claim_label: "[A]",
      protocol_finality_proved: false,
      transaction_submission: false,
      asset_execution_enabled: false,
      funding_enabled: false,
      planetary_live_scale_proved: false,
      asset_recovery_executor: "DISARMED"
    }
  };
  const artifact = { ...payload, artifact_root: domainHash(benchmarkDomain, payload) };
  await writeNewArtifact(output, artifact);
  console.log(canonicalJson({
    claim_label: "[EXP]",
    file: output,
    artifact_root: artifact.artifact_root,
    source_commit: build.source_commit,
    source_clean: build.source_clean,
    completed_tasks: measurements.completed_tasks,
    distinct_synthetic_subjects_exercised: measurements.distinct_synthetic_subjects_exercised,
    completed_tasks_per_second: measurements.completed_tasks_per_second,
    passed: acceptance.passed
  }).trimEnd());
}

await main();
