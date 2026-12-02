import { writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { canonicalJson, domainHash } from "../src/canonical.mjs";
import { captureBuild } from "../src/evidence/build.mjs";
import { AUTHORITY_BOUNDARY } from "../src/evidence/acceptance.mjs";
import { createRoutingTable, SparseSubjectIndex } from "../src/federation/routing.mjs";

const [countText, output, ...extra] = process.argv.slice(2);
const count = Number(countText);
if (!Number.isSafeInteger(count) || count < 1 || count > 1_000_000 || !output || extra.length) {
  throw new Error("Usage: node scripts/benchmark-routing.mjs SYNTHETIC_SUBJECTS NEW_OUTPUT_FILE");
}

const repoDir = fileURLToPath(new URL("..", import.meta.url));
const build = captureBuild({ repoDir });
if (!build.source_clean) throw new Error("ROUTING_BENCHMARK_NEEDS_CLEAN_SOURCE");
const cells = [
  { id: "west-a", field: "west-1", region: "west", weight: 1 },
  { id: "west-b", field: "west-1", region: "west", weight: 1 },
  { id: "east-a", field: "east-1", region: "east", weight: 1 },
  { id: "east-b", field: "east-1", region: "east", weight: 1 }
];
const tables = [
  createRoutingTable({ planet: "lab", revision: 1, cells }),
  createRoutingTable({
    planet: "lab", revision: 2,
    cells: [...cells, { id: "west-c", field: "west-1", region: "west", weight: 1 }]
  })
];
const index = new SparseSubjectIndex(tables[0], count);
const subject = (i) => `device-${i}`;
const region = (i) => i % 2 === 0 ? "west" : "east";
const startedAt = new Date().toISOString();
const start = process.hrtime.bigint();
const elapsedUs = () => Number((process.hrtime.bigint() - start) / 1_000n);
const before = process.resourceUsage();
for (let i = 0; i < count; i++) {
  index.register({ namespace: "synthetic", subject: subject(i), region: region(i) });
}
const insertEnd = elapsedUs();
const initialPlacement = [];
const virtualShards = new Set();
for (let i = 0; i < count; i++) {
  const route = index.discover("synthetic", subject(i));
  if (!route || route.region !== region(i)) throw new Error("ROUTING_LOOKUP_MISMATCH");
  initialPlacement.push(route.cell);
  virtualShards.add(route.shard);
}
const lookupEnd = elapsedUs();
index.adopt(tables[1]);
let movements = 0;
const placement = new Map();
for (let i = 0; i < count; i++) {
  const route = index.discover("synthetic", subject(i));
  if (!route || route.region !== region(i) || route.revision !== 2) throw new Error("ROUTING_REVISION_MISMATCH");
  if (route.cell !== initialPlacement[i]) {
    if (route.cell !== "west-c") throw new Error("UNEXPECTED_PLACEMENT_MOVEMENT");
    movements++;
  }
  placement.set(route.cell, (placement.get(route.cell) ?? 0) + 1);
}
const finish = elapsedUs();
const endedAt = new Date().toISOString();
const after = process.resourceUsage();
if (build.build_root !== captureBuild({ repoDir }).build_root) throw new Error("ROUTING_BENCHMARK_SOURCE_CHANGED");
const workload = { claim_label: "[EXP]", requested_synthetic_subjects: count, cells, added_cell: tables[1].cell("west-c") };
const payload = {
  artifact_type: "LifeppRoutingIndexBenchmark", artifact_version: "1.0.0",
  claim_label: "[EXP]", evidence_class: "MEASURED_SINGLE_HOST_ROUTING_INDEX",
  source_commit: build.source_commit, build_root: build.build_root,
  toolchain: build.toolchain,
  workload, workload_root: domainHash("lifepp:lab:routing-workload:v1", workload),
  started_at: startedAt, ended_at: endedAt, clock: "process.hrtime.bigint",
  routing_roots: tables.map((table) => table.root),
  actual_index_entries: index.size, real_online_subjects_observed: 0,
  discovered_virtual_shards: virtualShards.size,
  moved_subjects: movements, migrated_cell: "west-c", placement_after: Object.fromEntries(placement),
  raw_phase_ended_at_us: [insertEnd, lookupEnd, finish],
  observed_cpu_us: after.userCPUTime + after.systemCPUTime - before.userCPUTime - before.systemCPUTime,
  process_peak_rss_bytes: after.maxRSS * 1024,
  authority: { claim_label: "[A]", ...AUTHORITY_BOUNDARY }
};
await writeFile(output, canonicalJson({
  ...payload, artifact_root: domainHash("lifepp:lab:routing-index-benchmark:v1", payload)
}), { flag: "wx" });
