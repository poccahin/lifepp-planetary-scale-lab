import { fork } from 'node:child_process';
import { readFile, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { canonicalJson, domainHash } from '../src/canonical.mjs';
import { captureBuild } from '../src/evidence/build.mjs';
import { AUTHORITY_BOUNDARY } from '../src/evidence/acceptance.mjs';
import { runProbe, startProbeServer } from '../src/network-probe/probe.mjs';

const [command, argument, output] = process.argv.slice(2);
const repoDir = fileURLToPath(new URL('../', import.meta.url));

function cleanBuild() {
  const build = captureBuild({ repoDir });
  if (!build.source_clean) throw new Error('NETWORK_PROBE_REQUIRES_CLEAN_COMMITTED_SOURCE');
  return build;
}

async function config(path) {
  const value = JSON.parse(await readFile(path, 'utf8'));
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('PROBE_CONFIG_REQUIRED');
  if (value.tlsFiles) {
    const { ca, cert, key } = value.tlsFiles;
    if (![ca, cert, key].every((item) => typeof item === 'string' && item)) throw new Error('PROBE_TLS_FILE_PATHS_REQUIRED');
    value.tls = { ca: await readFile(ca), cert: await readFile(cert), key: await readFile(key) };
    delete value.tlsFiles;
  }
  if (value.tls && !Buffer.isBuffer(value.tls.key)) throw new Error('PROBE_USE_TLS_FILE_PATHS');
  return value;
}

async function saveMeasurement(measurement, path, build, processCount = null) {
  const after = cleanBuild();
  if (build.build_root !== after.build_root) throw new Error('NETWORK_PROBE_SOURCE_CHANGED_DURING_RUN');
  const payload = {
    artifact_type: 'LifeppNetworkProbe', artifact_version: '1.0.0', claim_label: '[EXP]',
    source_commit: build.source_commit, build_root: build.build_root,
    local_server_processes_spawned: processCount,
    measurement,
    multi_region_acceptance_proved: false,
    independent_host_acceptance_proved: false,
    authority: { claim_label: '[A]', ...AUTHORITY_BOUNDARY }
  };
  const artifact = { ...payload, artifact_root: domainHash('lifepp:bounded-network-probe:v1', payload) };
  await writeFile(path, canonicalJson(artifact), { flag: 'wx' });
  console.log(canonicalJson({ claim_label: '[EXP]', artifact_root: artifact.artifact_root, passed: measurement.passed }).trimEnd());
  if (!measurement.passed) process.exitCode = 1;
}

async function localPeer(build) {
  const child = fork(new URL('../src/network-probe/server-child.mjs', import.meta.url), [], {
    stdio: ['ignore', 'ignore', 'inherit', 'ipc']
  });
  try {
    const endpoint = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('PROBE_LOCAL_CHILD_START_TIMEOUT')), 5000);
      child.once('error', (error) => { clearTimeout(timer); reject(error); });
      child.once('exit', (code) => { clearTimeout(timer); reject(new Error(`PROBE_LOCAL_CHILD_EXIT:${code}`)); });
      child.once('message', (message) => {
        clearTimeout(timer);
        if (message.error) reject(new Error(message.error)); else resolve(message);
      });
      child.send({ maxRequests: 32, maxDurationMs: 30000, provenance: build });
    });
    return { child, endpoint };
  } catch (error) { child.kill(); throw error; }
}

if (command === 'loopback' && argument && !output) {
  const build = cleanBuild();
  const peers = [];
  try {
    peers.push(await localPeer(build));
    peers.push(await localPeer(build));
    const measurement = await runProbe({
      targets: peers.map(({ endpoint }) => ({ address: endpoint.address, port: endpoint.port, expectedBuildRoot: build.build_root })),
      iterations: 8, payloadBytes: 4096
    });
    await saveMeasurement(measurement, argument, build, peers.length);
  } finally {
    for (const { child } of peers) {
      child.disconnect();
      const timer = setTimeout(() => child.kill(), 2000);
      timer.unref();
      child.once('exit', () => clearTimeout(timer));
    }
  }
} else if (command === 'serve' && argument && !output) {
  const build = cleanBuild();
  const options = await config(argument);
  const server = await startProbeServer({ ...options, provenance: build });
  console.log(canonicalJson({ claim_label: '[EXP]', address: server.address, port: server.port, source_commit: build.source_commit }).trimEnd());
  for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, async () => { await server.close(); });
} else if (command === 'run' && argument && output) {
  const build = cleanBuild();
  const options = await config(argument);
  await saveMeasurement(await runProbe(options), output, build);
} else {
  throw new Error('USAGE: network-probe.mjs loopback OUTPUT | serve CONFIG | run CONFIG OUTPUT');
}
