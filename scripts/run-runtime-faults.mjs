import { writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { canonicalJson, domainHash } from "../src/canonical.mjs";
import { captureBuild } from "../src/evidence/build.mjs";
import { runRuntimeFaults, workload } from "../src/runtime-faults/drills.mjs";
import { verifyFaultObservations } from "../src/runtime-faults/observations.mjs";

const [flag, output, ...extra] = process.argv.slice(2);
if (flag !== "--output" || !output || extra.length) {
  throw new Error("Usage: node scripts/run-runtime-faults.mjs --output <new-json-file>");
}
const repoDir = fileURLToPath(new URL("..", import.meta.url));
const build = captureBuild({ repoDir });
const started = process.hrtime.bigint();
const started_at = new Date().toISOString();
const results = await runRuntimeFaults();
const finished_at = new Date().toISOString();
const elapsed_ns = Number(process.hrtime.bigint() - started);
verifyFaultObservations(results, workload);
if (captureBuild({ repoDir }).build_root !== build.build_root) throw new Error("FAULT_DRILL_BUILD_CHANGED");

const record = {
  artifact_type: "LifeppRuntimeFaultDrills",
  artifact_version: "1.0.0",
  claim_label: "[EXP]",
  evidence_class: "MEASURED_SINGLE_HOST",
  build,
  host: { platform: process.platform, arch: process.arch },
  started_at,
  finished_at,
  elapsed_ns,
  workload,
  workload_root: domainHash("lifepp:runtime-fault-drills:workload:v1", workload),
  results,
  unavailable: {
    claim_label: "[A]",
    physical_disk_exhaustion: "UNRUN",
    physical_region_outage: "UNRUN",
    network_layer_partition: "UNRUN",
    independent_site_replay: "UNRUN"
  },
  planetary_live_scale_proved: false,
  protocol_finality_proved: false,
  autonomous_protocol_merge: false,
  funding_enabled: false,
  transaction_submission: false,
  asset_execution_enabled: false,
  asset_recovery_executor: "DISARMED"
};
const artifact_root = domainHash("lifepp:runtime-fault-drills:v1", record);
await writeFile(output, canonicalJson({ ...record, artifact_root }), { flag: "wx" });
console.log(canonicalJson({ claim_label: "[EXP]", artifact_root, drills_passed: results.length }).trim());
