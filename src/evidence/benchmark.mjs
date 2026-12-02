import { canonicalize, domainHash } from '../canonical.mjs';
import { benchmarkWorkloadRoot, rederiveMeasurements, validateRaw } from '../benchmark/metrics.mjs';
import { benchmarkDomain } from '../benchmark/workload.mjs';
import { assertAuthorityBoundary, timestamp } from './acceptance.mjs';

export function verifyBenchmark(run, build) {
  const { artifact_root: artifactRoot, ...payload } = run;
  if (run.artifact_type !== 'LifeppLocalBenchmark' || run.artifact_version !== '1.0.0'
    || run.claim_label !== '[EXP]' || run.evidence_class !== 'MEASURED_SINGLE_HOST_EXPERIMENT'
    || artifactRoot !== domainHash(benchmarkDomain, payload)) throw new Error('BENCHMARK_ARTIFACT_INVALID');
  if (canonicalize(run.build) !== canonicalize(build)) throw new Error('BENCHMARK_BUILD_MISMATCH');
  if (run.host?.claim_label !== '[EXP]' || run.host.execution_scope !== 'SINGLE_HOST_LOCAL_CHILD_PROCESSES'
    || run.host.platform !== build.toolchain.platform || run.host.architecture !== build.toolchain.architecture) {
    throw new Error('BENCHMARK_HOST_MISMATCH');
  }
  if (timestamp(run.time?.started_at) > timestamp(run.time?.ended_at)) throw new Error('BENCHMARK_TIME_ORDER_INVALID');
  if (run.authority?.claim_label !== '[A]') throw new Error('BENCHMARK_AUTHORITY_LABEL_REQUIRED');
  assertAuthorityBoundary(run.authority);
  if (run.workload_root !== benchmarkWorkloadRoot(run.workload)) throw new Error('BENCHMARK_WORKLOAD_ROOT_MISMATCH');

  const acceptance = validateRaw(run);
  const measurements = rederiveMeasurements(run);
  if (canonicalize(run.acceptance) !== canonicalize(acceptance)) throw new Error('BENCHMARK_ACCEPTANCE_MISMATCH');
  if (canonicalize(run.measurements) !== canonicalize(measurements)) throw new Error('BENCHMARK_MEASUREMENT_MISMATCH');
  return {
    artifact_root: artifactRoot,
    started_at: run.time.started_at,
    finished_at: run.time.ended_at,
    workload: run.workload,
    measurements,
    passed: acceptance.passed,
  };
}
