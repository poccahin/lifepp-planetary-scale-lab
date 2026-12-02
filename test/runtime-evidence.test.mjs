import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { canonicalJson } from '../src/canonical.mjs';
import { acceptanceReport } from '../src/evidence/acceptance.mjs';
import { captureBuild, verifyBuild } from '../src/evidence/build.mjs';
import { createBundle, readBundle } from '../src/evidence/bundle.mjs';

test('committed bytes anchor the reproducible source bundle and runtime inventory', async (t) => {
  const scratch = await mkdtemp(join(tmpdir(), 'lifepp-evidence-test.'));
  t.after(() => rm(scratch, { recursive: true, force: true }));
  const checkout = join(scratch, 'source');
  const artifacts = join(scratch, 'output');
  await Promise.all([mkdir(checkout), mkdir(artifacts)]);
  const git = (...args) => execFileSync('git', ['-C', checkout, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
  git('init', '-q');
  const manifest = join(checkout, 'package.json');
  await writeFile(manifest, '{"name":"evidence-unit-test","version":"1.0.0","license":"Apache-2.0"}\n');
  git('add', 'package.json');
  git('-c', 'user.name=Evidence Test', '-c', 'user.email=evidence-test@invalid.example',
    '-c', 'commit.gpgsign=false', 'commit', '-qm', 'test source snapshot');

  const first = captureBuild({ repoDir: checkout });
  const second = captureBuild({ repoDir: checkout });
  assert.deepEqual(first, second);
  assert.equal(first.source_commit, git('rev-parse', 'HEAD').toString().trim());
  const { build, index, sbom } = createBundle(first);
  for (const [name, value] of [['build.json', build], ['bundle.json', index], ['sbom.cdx.json', sbom]]) {
    await writeFile(join(artifacts, name), canonicalJson(value));
  }
  assert.deepEqual((await readBundle(artifacts, second)).index, index);

  await writeFile(join(artifacts, 'sbom.cdx.json'), canonicalJson({ ...sbom, components: [] }));
  await assert.rejects(readBundle(artifacts, second), /BUILD_BUNDLE_OR_SBOM_MISMATCH/);
  await writeFile(manifest, 'changed working file\n');
  assert.throws(() => verifyBuild(build, captureBuild({ repoDir: checkout })), /CLEAN_RUNTIME_BUILD_REQUIRED/);
});

test('local tier evidence cannot skip prerequisites or establish production and independence', () => {
  const bundle = { source_commit: 'source', build_root: 'build', bundle_root: 'bundle' };
  const run = (size, started, finished, passed = true) => ({
    artifact_root: `run-${size}`,
    workload: { logical_identities: size, tasks: size, traffic: 'steady', hot_fraction: 0, kill_worker: false },
    measurements: {
      logical_identities_indexed: size,
      distinct_synthetic_subjects_exercised: size,
      completed_tasks: size,
      execution_seconds: 1,
      completed_tasks_per_second: size,
      completion_windows: [{ duration_us: 1_000_000, completions: size }],
      minimum_full_second_completions: size,
    },
    started_at: started,
    finished_at: finished,
    passed,
  });
  const baseline = run(100, '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z');
  const next = run(1000, '2026-01-01T00:00:03.000Z', '2026-01-01T00:00:04.000Z');
  assert.throws(() => acceptanceReport(bundle, [next]), /RUNTIME_TIER_PREREQUISITE_UNMET/);
  assert.throws(() => acceptanceReport(bundle, [{ ...baseline, passed: false }, next]), /RUNTIME_TIER_PREREQUISITE_UNMET/);
  assert.throws(() => acceptanceReport(bundle, [baseline, { ...next, started_at: baseline.started_at }]),
    /RUNTIME_TIER_PREREQUISITE_UNMET/);

  const report = acceptanceReport(bundle, [baseline, next]);
  assert.equal(report.tiers[1].status, 'PASS_SINGLE_HOST');
  assert.equal(report.tiers[1].whole_second_coverage.consecutive_full_seconds_with_completions, 1);
  assert.equal(report.tiers[2].status, 'PENDING');
  assert.equal(report.gates.find((gate) => gate.id === 'R5').status, 'PENDING');
  assert.equal(report.production_acceptance_proved, false);
  assert.equal(report.authority.protocol_finality_proved, false);
});
