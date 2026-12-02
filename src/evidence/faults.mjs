import { canonicalize, domainHash } from '../canonical.mjs';
import { workload } from '../runtime-faults/drills.mjs';
import { verifyFaultObservations } from '../runtime-faults/observations.mjs';
import { assertAuthorityBoundary, timestamp } from './acceptance.mjs';

const FAULT_DOMAIN = 'lifepp:runtime-fault-drills:v1';
const WORKLOAD_DOMAIN = 'lifepp:runtime-fault-drills:workload:v1';
const LOCAL_LIMITATIONS = {
  claim_label: '[A]',
  physical_disk_exhaustion: 'UNRUN',
  physical_region_outage: 'UNRUN',
  network_layer_partition: 'UNRUN',
  independent_site_replay: 'UNRUN',
};

export function verifyFaults(run, build) {
  const { artifact_root: artifactRoot, ...payload } = run;
  if (run.artifact_type !== 'LifeppRuntimeFaultDrills' || run.artifact_version !== '1.0.0'
    || run.claim_label !== '[EXP]' || run.evidence_class !== 'MEASURED_SINGLE_HOST'
    || artifactRoot !== domainHash(FAULT_DOMAIN, payload)) throw new Error('FAULT_DRILL_ARTIFACT_INVALID');
  if (canonicalize(run.build) !== canonicalize(build)) throw new Error('FAULT_DRILL_BUILD_MISMATCH');
  if (run.host?.platform !== build.toolchain.platform || run.host?.arch !== build.toolchain.architecture) {
    throw new Error('FAULT_DRILL_HOST_MISMATCH');
  }
  if (timestamp(run.started_at) > timestamp(run.finished_at)
    || !Number.isSafeInteger(run.elapsed_ns) || run.elapsed_ns <= 0) throw new Error('FAULT_DRILL_TIMING_INVALID');
  assertAuthorityBoundary(run);
  if (run.autonomous_protocol_merge !== false || canonicalize(run.unavailable) !== canonicalize(LOCAL_LIMITATIONS)) {
    throw new Error('FAULT_DRILL_SCOPE_INVALID');
  }
  if (canonicalize(run.workload) !== canonicalize(workload) || run.workload_root !== domainHash(WORKLOAD_DOMAIN, workload)) {
    throw new Error('FAULT_DRILL_WORKLOAD_MISMATCH');
  }
  verifyFaultObservations(run.results, run.workload);
  if (run.results.reduce((sum, row) => sum + row.elapsed_ns, 0) > run.elapsed_ns) throw new Error('FAULT_DRILL_TIMING_OVERLAP');
  return run;
}
