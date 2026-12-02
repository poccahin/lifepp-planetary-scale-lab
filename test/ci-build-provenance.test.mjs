import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, mkdir, readFile, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { compareCurrentBuilds, REPORT_FILES, validateProvenance } from "../scripts/ci-build-provenance.mjs";
import { domainHash, sha256 } from "../src/canonical.mjs";

const context = {
  source_commit: "a".repeat(40),
  repository: "example/scale-lab",
  workflow_run_id: "123",
  workflow_run_attempt: "1"
};

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), "scale-ci-provenance-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const directories = [join(root, "ubuntu"), join(root, "macos")];
  for (let index = 0; index < directories.length; index += 1) {
    const directory = directories[index];
    await mkdir(directory);
    const reports = {};
    for (const name of REPORT_FILES) {
      const bytes = await readFile(new URL(`../reports/${name}`, import.meta.url));
      await writeFile(join(directory, name), bytes);
      reports[name] = sha256(bytes);
    }
    const payload = {
      artifact_type: "CurrentBuildProvenance",
      claim_label: "[EXP]",
      ...context,
      build_platform: index === 0 ? "github-ubuntu-x64" : "github-macos-arm64",
      runner_os: index === 0 ? "Linux" : "macOS",
      runner_arch: index === 0 ? "x64" : "arm64",
      executor_control_domain: "github.com",
      node_version: "v22.0.0",
      reports
    };
    await writeFile(join(directory, "build-provenance.json"), JSON.stringify({
      ...payload, provenance_root: domainHash("lifepp:current-build-provenance:v1", payload)
    }));
  }
  return directories;
}

async function mutateProvenance(directory, mutation) {
  const path = join(directory, "build-provenance.json");
  const provenance = JSON.parse(await readFile(path, "utf8"));
  mutation(provenance);
  const { provenance_root: _root, ...payload } = provenance;
  provenance.provenance_root = domainHash("lifepp:current-build-provenance:v1", payload);
  await writeFile(path, JSON.stringify(provenance));
}

test("current OS/architecture equality cannot accept independent platforms or refresh historical attestations", async (t) => {
  const [left, right] = await fixture(t);
  const result = await compareCurrentBuilds(left, right, context);
  assert.equal(result.artifact_roots_equal, true);
  assert.equal(result.build_variants_reproduced, 2);
  assert.equal(result.current_commit_executor_infrastructure_count, 1);
  assert.equal(result.current_commit_independent_platform_acceptance, false);
  assert.equal(result.historical_attestations_revalidated, false);
  const { comparison_root: root, ...payload } = result;
  assert.equal(root, domainHash("lifepp:current-commit-build-comparison:v1", payload));
});

for (const key of ["source_commit", "repository", "workflow_run_id", "workflow_run_attempt"]) {
  test(`current comparison rejects a different ${key}`, async (t) => {
    const [left, right] = await fixture(t);
    await mutateProvenance(right, (value) => { value[key] = "different"; });
    await assert.rejects(compareCurrentBuilds(left, right, context), new RegExp(`CURRENT_BUILD_CONTEXT_MISMATCH:${key}`));
  });
}

test("current comparison rejects an x64 runner mislabeled as macOS arm64", async (t) => {
  const [left, right] = await fixture(t);
  await mutateProvenance(right, (value) => { value.runner_arch = "x64"; });
  await assert.rejects(compareCurrentBuilds(left, right, context), /BUILD_VARIANT_MISMATCH/);
});

test("current comparison rejects report bytes changed after provenance was recorded", async (t) => {
  const [left, right] = await fixture(t);
  await writeFile(join(right, REPORT_FILES[0]), "changed\n");
  await assert.rejects(compareCurrentBuilds(left, right, context), /REPORT_PROVENANCE_MISMATCH/);
});

test("current comparison rejects divergent reports even when their provenance hashes match", async (t) => {
  const [left, right] = await fixture(t);
  const bytes = "different evidence\n";
  await writeFile(join(right, REPORT_FILES[0]), bytes);
  await mutateProvenance(right, (value) => { value.reports[REPORT_FILES[0]] = sha256(bytes); });
  await assert.rejects(compareCurrentBuilds(left, right, context), /CURRENT_BUILD_ARTIFACT_DIVERGENCE/);
});

test("current comparison rejects additional report artifacts", async (t) => {
  const [left, right] = await fixture(t);
  await writeFile(join(right, "unexpected.json"), "{}\n");
  await assert.rejects(compareCurrentBuilds(left, right, context), /UNEXPECTED_REPORT_FILE_SET/);
});

test("current comparison verifies the domain-separated provenance root", async (t) => {
  const [left, right] = await fixture(t);
  const path = join(right, "build-provenance.json");
  const provenance = JSON.parse(await readFile(path, "utf8"));
  provenance.provenance_root = `sha256:${"0".repeat(64)}`;
  await writeFile(path, JSON.stringify(provenance));
  await assert.rejects(compareCurrentBuilds(left, right, context), /PROVENANCE_ROOT_MISMATCH/);
});

test("missing current-run context never validates a provenance record", () => {
  assert.throws(() => validateProvenance({ artifact_type: "CurrentBuildProvenance", claim_label: "[EXP]" }, {}), /CURRENT_BUILD_CONTEXT_MISMATCH/);
});
