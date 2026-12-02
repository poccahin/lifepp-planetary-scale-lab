import { execFile } from "node:child_process";
import { readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import { pathToFileURL } from "node:url";
import { canonicalJson, domainHash, sha256 } from "../src/canonical.mjs";

const execFileAsync = promisify(execFile);
export const REPORT_FILES = Object.freeze([
  "planetary-scale-evidence-certificate.json",
  "platform-reproduction-verification.json",
  "scale-lab-run.json"
]);

async function reportHashes(directory) {
  const names = await readdir(directory);
  const reports = names.filter((name) => name !== "build-provenance.json").sort();
  if (canonicalJson(reports) !== canonicalJson([...REPORT_FILES].sort())) throw new Error("UNEXPECTED_REPORT_FILE_SET");
  return Object.fromEntries(await Promise.all(REPORT_FILES.map(async (name) => [
    name, sha256(await readFile(join(directory, name)))
  ])));
}

export function validateProvenance(provenance, expected) {
  if (provenance.claim_label !== "[EXP]" || provenance.artifact_type !== "CurrentBuildProvenance") throw new Error("INVALID_PROVENANCE_TYPE");
  for (const key of ["source_commit", "repository", "workflow_run_id", "workflow_run_attempt"]) {
    if (!expected[key] || provenance[key] !== expected[key]) throw new Error(`CURRENT_BUILD_CONTEXT_MISMATCH:${key}`);
  }
  if (!/^[a-f0-9]{40}$/.test(provenance.source_commit)) throw new Error("FULL_SOURCE_COMMIT_REQUIRED");
  if (provenance.build_platform !== expected.build_platform
    || provenance.runner_os !== expected.runner_os
    || provenance.runner_arch !== expected.runner_arch) throw new Error("BUILD_VARIANT_MISMATCH");
  if (provenance.executor_control_domain !== "github.com") throw new Error("BUILD_EXECUTOR_MISMATCH");
  if (!/^v22\./.test(provenance.node_version)) throw new Error("CI_NODE_22_REQUIRED");
  const { provenance_root: recordedRoot, ...payload } = provenance;
  if (domainHash("lifepp:current-build-provenance:v1", payload) !== recordedRoot) throw new Error("PROVENANCE_ROOT_MISMATCH");
}

export async function recordBuildProvenance(directory, env = process.env) {
  if (env.GITHUB_ACTIONS !== "true") throw new Error("GITHUB_ACTIONS_CONTEXT_REQUIRED");
  const { stdout } = await execFileAsync("git", ["rev-parse", "HEAD"]);
  const sourceCommit = stdout.trim();
  const payload = {
    artifact_type: "CurrentBuildProvenance",
    artifact_version: "1.0.0",
    claim_label: "[EXP]",
    evidence_scope: "CURRENT_COMMIT_GITHUB_BUILD_VARIANT",
    source_commit: sourceCommit,
    repository: env.GITHUB_REPOSITORY,
    workflow_run_id: env.GITHUB_RUN_ID,
    workflow_run_attempt: env.GITHUB_RUN_ATTEMPT,
    build_platform: env.BUILD_PLATFORM,
    executor_control_domain: "github.com",
    runner_os: process.platform === "darwin" ? "macOS" : process.platform === "linux" ? "Linux" : process.platform,
    runner_arch: process.arch,
    node_version: process.version,
    reports: await reportHashes(directory)
  };
  const provenance = {
    ...payload,
    provenance_root: domainHash("lifepp:current-build-provenance:v1", payload)
  };
  validateProvenance(provenance, {
    source_commit: env.EXPECTED_SOURCE_COMMIT,
    repository: env.GITHUB_REPOSITORY,
    workflow_run_id: env.GITHUB_RUN_ID,
    workflow_run_attempt: env.GITHUB_RUN_ATTEMPT,
    build_platform: env.BUILD_PLATFORM,
    runner_os: env.EXPECTED_RUNNER_OS,
    runner_arch: env.EXPECTED_RUNNER_ARCH
  });
  await writeFile(join(directory, "build-provenance.json"), canonicalJson(provenance));
}

export async function compareCurrentBuilds(leftDirectory, rightDirectory, context) {
  const variants = [
    { directory: leftDirectory, build_platform: "github-ubuntu-x64", runner_os: "Linux", runner_arch: "x64" },
    { directory: rightDirectory, build_platform: "github-macos-arm64", runner_os: "macOS", runner_arch: "arm64" }
  ];
  const hashes = [];
  for (const variant of variants) {
    const provenance = JSON.parse(await readFile(join(variant.directory, "build-provenance.json"), "utf8"));
    validateProvenance(provenance, { ...context, ...variant });
    const actual = await reportHashes(variant.directory);
    if (canonicalJson(actual) !== canonicalJson(provenance.reports)) throw new Error("REPORT_PROVENANCE_MISMATCH");
    hashes.push(actual);
  }
  if (canonicalJson(hashes[0]) !== canonicalJson(hashes[1])) throw new Error("CURRENT_BUILD_ARTIFACT_DIVERGENCE");
  const payload = {
    artifact_type: "CurrentCommitBuildComparison",
    artifact_version: "1.0.0",
    claim_label: "[EXP]",
    evidence_scope: "CURRENT_COMMIT_CROSS_OS_ARCH_DETERMINISM",
    ...context,
    artifact_roots_equal: true,
    build_variants_reproduced: 2,
    current_commit_executor_infrastructure_count: 1,
    executor_control_domains: ["github.com"],
    current_commit_independent_platform_acceptance: false,
    historical_attestations_revalidated: false,
    protocol_authority_implied: false,
    planetary_live_scale_proved: false,
    reports: hashes[0]
  };
  return {
    ...payload,
    comparison_root: domainHash("lifepp:current-commit-build-comparison:v1", payload)
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [command, left, right] = process.argv.slice(2);
  if (command === "record" && left) {
    await recordBuildProvenance(left);
  } else if (command === "compare" && left && right) {
    const result = await compareCurrentBuilds(left, right, {
      source_commit: process.env.EXPECTED_SOURCE_COMMIT,
      repository: process.env.GITHUB_REPOSITORY,
      workflow_run_id: process.env.GITHUB_RUN_ID,
      workflow_run_attempt: process.env.GITHUB_RUN_ATTEMPT
    });
    console.log(canonicalJson(result).trimEnd());
  } else {
    throw new Error("USAGE: ci-build-provenance.mjs record REPORTS | compare LEFT_REPORTS RIGHT_REPORTS");
  }
}
