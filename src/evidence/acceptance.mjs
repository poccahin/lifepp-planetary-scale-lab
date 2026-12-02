import { domainHash } from '../canonical.mjs';

const ACCEPTANCE_DOMAIN = 'lifepp:runtime-acceptance:v1';
const TIERS = [100, 1000, 10000, 100000, 200000];

export const AUTHORITY_BOUNDARY = Object.freeze({
  planetary_live_scale_proved: false,
  protocol_finality_proved: false,
  transaction_submission: false,
  funding_enabled: false,
  asset_execution_enabled: false,
  asset_recovery_executor: 'DISARMED',
});

export function assertAuthorityBoundary(value) {
  for (const [field, expected] of Object.entries(AUTHORITY_BOUNDARY)) {
    if (value?.[field] !== expected) throw new Error(`RUNTIME_AUTHORITY_BOUNDARY_VIOLATION:${field}`);
  }
}

export function timestamp(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/.test(value)) {
    throw new Error('RUNTIME_TIMESTAMP_INVALID');
  }
  const milliseconds = Date.parse(value);
  if (!Number.isFinite(milliseconds) || new Date(milliseconds).toISOString() !== value) {
    throw new Error('RUNTIME_TIMESTAMP_INVALID');
  }
  return milliseconds;
}

function state(id, status, evidence) {
  return { id, status, claim_label: '[EXP]', evidence };
}

function wholeSecondCoverage(measurements) {
  const full = measurements.completion_windows.filter((window) => window.duration_us === 1_000_000);
  let streak = 0;
  let longest = 0;
  for (const window of full) {
    streak = window.completions > 0 ? streak + 1 : 0;
    longest = Math.max(longest, streak);
  }
  return {
    claim_label: '[EXP]',
    status: full.length === 0 ? 'SHORTER_THAN_ONE_SECOND'
      : longest < full.length ? 'FULL_SECOND_WINDOWS_WITH_IDLE_INTERVALS' : 'COMPLETIONS_IN_ALL_FULL_SECONDS',
    whole_second_windows: full.length,
    consecutive_full_seconds_with_completions: longest,
    minimum_completions_in_a_full_second: measurements.minimum_full_second_completions,
  };
}

export function acceptanceReport(bundle, runs, faults) {
  const local = runs.filter((run) => run.workload.hot_fraction === 0 && run.workload.kill_worker === false
    && run.workload.traffic === 'steady' && run.workload.tasks >= run.workload.logical_identities);
  const supplementary = runs.filter((run) => !local.includes(run));
  const labels = new Set();
  for (const run of runs) {
    if (labels.has(run.artifact_root)) throw new Error('DUPLICATE_RUNTIME_RUN');
    labels.add(run.artifact_root);
  }
  if (local.length > TIERS.length) throw new Error('RUNTIME_TIER_SEQUENCE_INVALID');

  let priorFinish = -Infinity;
  let priorPassed = true;
  const tiers = TIERS.map((tier, index) => {
    const run = local[index];
    if (!run) return { logical_subject_target: tier, claim_label: '[EXP]', status: 'PENDING' };
    if (!priorPassed || run.workload.logical_identities !== tier || timestamp(run.started_at) < priorFinish) {
      throw new Error(`RUNTIME_TIER_PREREQUISITE_UNMET:${tier}`);
    }

    const measured = run.measurements;
    priorPassed = run.passed
      && measured.logical_identities_indexed === tier
      && measured.distinct_synthetic_subjects_exercised === tier
      && measured.completed_tasks >= tier;
    priorFinish = timestamp(run.finished_at);
    return {
      logical_subject_target: tier,
      claim_label: '[EXP]',
      status: priorPassed ? 'PASS_SINGLE_HOST' : 'FAIL',
      artifact_root: run.artifact_root,
      indexed_synthetic_subjects: measured.logical_identities_indexed,
      distinct_synthetic_subjects_exercised: measured.distinct_synthetic_subjects_exercised,
      completed_tasks: measured.completed_tasks,
      measured_execution_seconds: measured.execution_seconds,
      aggregate_completed_tasks_per_second: measured.completed_tasks_per_second,
      whole_second_coverage: wholeSecondCoverage(measured),
    };
  });

  const completedReferenceTiers = tiers.slice(0, 4).every((tier) => tier.status === 'PASS_SINGLE_HOST');
  const payload = {
    artifact_type: 'LifeppRuntimeAcceptance',
    artifact_version: '1.0.0',
    claim_label: '[EXP]',
    evidence_class: 'MEASURED_SINGLE_HOST_EXPERIMENT',
    source_commit: bundle.source_commit,
    build_root: bundle.build_root,
    bundle_root: bundle.bundle_root,
    scope: 'LOCAL_EXPERIMENTAL_EVIDENCE_CONTENT_VERIFICATION',
    gates: [
      state('R0', 'PASS', 'Pinned source, build manifest, SBOM and supplied artifact integrity verified'),
      state('R1', tiers[0].status, 'Synthetic subject index and completed work measured on one host'),
      state('R2', completedReferenceTiers ? 'PASS_SINGLE_HOST' : local.length && !priorPassed ? 'FAIL' : 'PENDING',
        'Sequential scale tiers through 100000 synthetic subjects'),
      state('R3', faults ? 'PASS_SINGLE_HOST' : 'PENDING', 'Local fault and replay drills'),
      state('R4', 'PENDING', 'Authorized multi-node and multi-region runs'),
      state('R5', 'PENDING', 'Current-source evidence from independently verified executor infrastructure'),
      state('R6', 'PENDING', 'Production verification and operational acceptance'),
    ],
    tiers,
    supplementary_benchmark_roots: supplementary.map((run) => ({
      claim_label: '[EXP]', artifact_root: run.artifact_root, passed: run.passed,
      logical_subject_target: run.workload.logical_identities,
      indexed_synthetic_subjects: run.measurements.logical_identities_indexed,
      distinct_synthetic_subjects_exercised: run.measurements.distinct_synthetic_subjects_exercised,
      completed_tasks: run.measurements.completed_tasks,
      traffic: run.workload.traffic,
      hot_fraction: run.workload.hot_fraction,
      worker_failure_injected: run.workload.kill_worker,
    })),
    fault_artifact_root: faults?.artifact_root ?? null,
    run_artifact_roots: runs.map((run) => run.artifact_root),
    independent_executor_attested: false,
    production_acceptance_proved: false,
    authority: { claim_label: '[A]', ...AUTHORITY_BOUNDARY },
  };
  return { ...payload, acceptance_root: domainHash(ACCEPTANCE_DOMAIN, payload) };
}
