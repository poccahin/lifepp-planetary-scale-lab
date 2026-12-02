import { createHash } from "node:crypto";

export const benchmarkDomain = "lifepp:local-benchmark:v1";
export const workloadDomain = "lifepp:local-benchmark-workload:v1";

export const defaultWorkload = Object.freeze({
  claim_label: "[EXP]",
  version: "1",
  logical_identities: 100,
  tasks: 100,
  workers: 2,
  sessions: 8,
  queue_capacity: 32,
  task_iterations: 20,
  hot_fraction: 0,
  offered_rate: 0,
  traffic: "steady",
  kill_worker: false,
  timeout_seconds: 180,
  host_hourly_usd_assumption: null
});

const ranges = {
  logical_identities: [1, 1_000_000],
  tasks: [1, 200_000],
  workers: [1, 16],
  sessions: [1, 256],
  queue_capacity: [1, 4096],
  task_iterations: [1, 100_000],
  offered_rate: [0, 20_000],
  timeout_seconds: [1, 600]
};

export function validateWorkload(workload) {
  if (Object.keys(workload).sort().join(",") !== Object.keys(defaultWorkload).sort().join(",")
    || workload.claim_label !== "[EXP]" || workload.version !== "1") throw new Error("Unknown workload definition");
  for (const [name, [minimum, maximum]] of Object.entries(ranges)) {
    if (!Number.isSafeInteger(workload[name]) || workload[name] < minimum || workload[name] > maximum) {
      throw new Error(`${name} must be an integer between ${minimum} and ${maximum}`);
    }
  }
  if (workload.tasks * workload.task_iterations > 20_000_000) throw new Error("CPU iteration budget exceeded");
  if (!Number.isFinite(workload.hot_fraction) || workload.hot_fraction < 0 || workload.hot_fraction > 1) {
    throw new Error("hot_fraction must be between 0 and 1");
  }
  if (!["steady", "tidal"].includes(workload.traffic) || (workload.traffic === "tidal" && !workload.offered_rate)) {
    throw new Error("tidal traffic requires an explicit offered rate");
  }
  if (typeof workload.kill_worker !== "boolean") throw new Error("kill_worker must be boolean");
  if (workload.host_hourly_usd_assumption !== null && (!Number.isFinite(workload.host_hourly_usd_assumption)
    || workload.host_hourly_usd_assumption <= 0)) throw new Error("The optional USD hourly cost must be positive");
  if (offerOffsetUs(workload.tasks - 1, workload) >= workload.timeout_seconds * 1_000_000) {
    throw new Error("Offer schedule exceeds timeout budget");
  }
  return workload;
}

export function offerOffsetUs(task, { tasks, offered_rate: rate, traffic }) {
  if (!rate) return 0;
  if (traffic === "steady") return Math.floor(task * 1_000_000 / rate);
  const edge = Math.floor(tasks / 3);
  const slow = Math.min(task, edge) + Math.max(0, task - 2 * edge);
  const fast = task - slow;
  return Math.floor((slow * 2 + fast / 2) * 1_000_000 / rate);
}

export function subjectNumber(task, { logical_identities: count, hot_fraction }) {
  if (hot_fraction === 0) return task % count;
  const selector = (Math.imul(task + 1, 2654435761) >>> 0) / 2 ** 32;
  return selector < hot_fraction ? task % Math.max(1, Math.floor(count / 100)) : task % count;
}

export function subjectId(number) {
  return `synthetic-${number}`;
}

export function taskDigest(task, subject, iterations) {
  let result = Buffer.from(`lifepp:bench-task:v1\0${task}\0${subject}`);
  for (let i = 0; i < iterations; i++) result = createHash("sha256").update(result).digest();
  return `sha256:${result.toString("hex")}`;
}

export function resourceSnapshot() {
  const usage = process.resourceUsage();
  return {
    user_cpu_us: usage.userCPUTime,
    system_cpu_us: usage.systemCPUTime,
    peak_rss_bytes: usage.maxRSS * 1024,
    fs_read_count: usage.fsRead,
    fs_write_count: usage.fsWrite
  };
}
