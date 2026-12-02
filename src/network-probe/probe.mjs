import http from 'node:http';
import https from 'node:https';
import { randomUUID } from 'node:crypto';
import { isIP } from 'node:net';
import { performance } from 'node:perf_hooks';

const PATH = '/lifepp-test-probe/v1/echo';
const MAX_BYTES = 256 * 1024;
const MAX_TOTAL_BYTES = 64 * 1024 * 1024;

function integer(value, minimum, maximum, name) {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) throw new Error(`PROBE_INVALID_${name}`);
  return value;
}

function addressKind(address) {
  if (typeof address !== 'string' || isIP(address) !== 4) throw new Error('PROBE_LITERAL_IPV4_REQUIRED');
  const [a, b] = address.split('.').map(Number);
  if (a === 127) return 'LOOPBACK';
  if (a === 10 || a === 172 && b >= 16 && b <= 31 || a === 192 && b === 168) return 'PRIVATE';
  throw new Error('PROBE_PUBLIC_OR_UNSUPPORTED_ADDRESS');
}

export function authorizeAddress(address, { approvedTestNodes = false, allowedAddresses = [], tls } = {}) {
  const kind = addressKind(address);
  if (kind === 'PRIVATE') {
    if (approvedTestNodes !== true || !Array.isArray(allowedAddresses)
      || !allowedAddresses.includes(address)) throw new Error('PROBE_APPROVED_PRIVATE_ADDRESS_REQUIRED');
    for (const entry of allowedAddresses) addressKind(entry);
    if (!tls?.ca || !tls?.cert || !tls?.key) throw new Error('PROBE_APPROVED_MTLS_MATERIAL_REQUIRED');
  }
  return kind;
}

function checkedTls(tls) {
  if (!tls) return {};
  if (!tls.ca || !tls.cert || !tls.key) throw new Error('PROBE_COMPLETE_MTLS_MATERIAL_REQUIRED');
  return { ca: tls.ca, cert: tls.cert, key: tls.key, minVersion: 'TLSv1.2', rejectUnauthorized: true };
}

function remoteAddress(socket) {
  const address = socket.remoteAddress;
  return address?.startsWith('::ffff:') ? address.slice(7) : address;
}

export async function startProbeServer({
  host = '127.0.0.1', port = 0, approvedTestNodes = false, allowedAddresses = [], tls,
  maxRequests = 1024, maxDurationMs = 60000, timeoutMs = 5000, provenance = null
} = {}) {
  const kind = authorizeAddress(host, { approvedTestNodes, allowedAddresses, tls });
  integer(port, 0, 65535, 'PORT');
  integer(maxRequests, 1, 4096, 'MAX_REQUESTS');
  integer(maxDurationMs, 100, 600000, 'MAX_DURATION');
  integer(timeoutMs, 100, 10000, 'TIMEOUT');
  if (provenance && (!/^[a-f0-9]{40,64}$/.test(provenance.source_commit)
    || !/^sha256:[a-f0-9]{64}$/.test(provenance.build_root))) throw new Error('PROBE_INVALID_SOURCE_PROVENANCE');
  const instance = randomUUID();
  let requests = 0;
  const handler = (request, response) => {
    const source = remoteAddress(request.socket);
    const authorized = kind === 'LOOPBACK' ? source?.startsWith('127.')
      : allowedAddresses.includes(source) && request.socket.authorized === true;
    if (!authorized) { response.writeHead(403).end(); return; }
    requests += 1;
    if (requests > maxRequests) { response.writeHead(429).end(); return; }
    const length = Number(request.headers['content-length']);
    if (request.method !== 'POST' || request.url !== PATH
      || !Number.isSafeInteger(length) || length < 1 || length > MAX_BYTES
      || request.headers['transfer-encoding']) { response.writeHead(400).end(); return; }
    let size = 0;
    const chunks = [];
    request.setTimeout(timeoutMs, () => request.destroy());
    request.on('data', (chunk) => {
      size += chunk.length;
      if (size > length) { request.destroy(); return; }
      chunks.push(chunk);
    });
    request.on('error', () => {});
    request.on('end', () => {
      if (size !== length) { response.writeHead(400).end(); return; }
      response.writeHead(200, {
        'content-type': 'application/octet-stream',
        'content-length': size,
        'x-lifepp-probe-instance': instance,
        'x-lifepp-probe-process': String(process.pid),
        'x-lifepp-probe-source': provenance?.source_commit ?? 'UNATTESTED',
        'x-lifepp-probe-build-root': provenance?.build_root ?? 'UNATTESTED',
        connection: 'close'
      });
      response.end(Buffer.concat(chunks));
    });
  };
  const server = tls ? https.createServer({ ...checkedTls(tls), requestCert: true }, handler) : http.createServer(handler);
  server.maxConnections = 16;
  server.maxRequestsPerSocket = 1;
  server.requestTimeout = timeoutMs;
  server.headersTimeout = timeoutMs;
  server.on('clientError', (_error, socket) => socket.destroy());
  server.on('tlsClientError', () => {});
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => { server.off('error', reject); resolve(); });
  });
  let closing;
  const close = () => {
    if (!closing) closing = new Promise((resolve) => {
      server.close(resolve);
      server.closeAllConnections();
    });
    return closing;
  };
  const timer = setTimeout(close, maxDurationMs);
  timer.unref();
  return {
    address: host, port: server.address().port, instance,
    close: async () => { clearTimeout(timer); await close(); }
  };
}

async function sample(target, payload, tls, timeoutMs) {
  const started = performance.now();
  return new Promise((resolve) => {
    let settled = false;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ ...result, elapsed_ms: performance.now() - started });
    };
    const request = (tls ? https : http).request({
      hostname: target.address, port: target.port, path: PATH, method: 'POST', agent: false,
      ...checkedTls(tls), ...(tls && target.serverName ? { servername: target.serverName } : {}),
      headers: { 'content-type': 'application/octet-stream', 'content-length': payload.length }
    }, (response) => {
      const chunks = [];
      let size = 0;
      response.on('data', (chunk) => {
        size += chunk.length;
        if (size > payload.length) { request.destroy(new Error('PROBE_OVERSIZE_RESPONSE')); return; }
        chunks.push(chunk);
      });
      response.on('error', (error) => finish({ passed: false, error: error.code ?? error.message }));
      response.on('end', () => {
        const valid = response.statusCode === 200 && Buffer.concat(chunks).equals(payload)
          && typeof response.headers['x-lifepp-probe-instance'] === 'string'
          && (!target.expectedBuildRoot || response.headers['x-lifepp-probe-build-root'] === target.expectedBuildRoot);
        finish(valid ? {
          passed: true, received_payload_bytes: size,
          server_instance: response.headers['x-lifepp-probe-instance'],
          server_process_id: response.headers['x-lifepp-probe-process'],
          remote_source_commit: response.headers['x-lifepp-probe-source'],
          remote_build_root: response.headers['x-lifepp-probe-build-root']
        } : { passed: false, error: 'PROBE_ECHO_OR_BUILD_IDENTITY_MISMATCH' });
      });
    });
    request.on('error', (error) => finish({ passed: false, error: error.code ?? error.message }));
    const timer = setTimeout(() => request.destroy(new Error('PROBE_TIMEOUT')), timeoutMs);
    request.end(payload);
  });
}

function percentile(values, percentile) {
  if (!values.length) return null;
  const ordered = [...values].sort((a, b) => a - b);
  return ordered[Math.max(0, Math.ceil(percentile * ordered.length) - 1)];
}

export async function runProbe({
  targets, approvedTestNodes = false, allowedAddresses = [], tls,
  iterations = 8, payloadBytes = 1024, timeoutMs = 3000
} = {}) {
  if (!Array.isArray(targets) || targets.length < 1 || targets.length > 8) throw new Error('PROBE_TARGET_COUNT_INVALID');
  integer(iterations, 1, 128, 'ITERATIONS');
  integer(payloadBytes, 1, MAX_BYTES, 'PAYLOAD_BYTES');
  integer(timeoutMs, 100, 10000, 'TIMEOUT');
  if (targets.length * iterations * payloadBytes > MAX_TOTAL_BYTES) throw new Error('PROBE_TOTAL_BYTES_LIMIT');
  if (targets.length * iterations * timeoutMs > 120000) throw new Error('PROBE_TOTAL_TIMEOUT_BUDGET_LIMIT');
  const identities = new Set();
  const kinds = targets.map((target) => {
    const kind = authorizeAddress(target.address, { approvedTestNodes, allowedAddresses, tls });
    integer(target.port, 1, 65535, 'PORT');
    const identity = `${target.address}:${target.port}`;
    if (identities.has(identity)) throw new Error('PROBE_DUPLICATE_TARGET');
    identities.add(identity);
    if (target.serverName !== undefined && (typeof target.serverName !== 'string'
      || !/^[a-zA-Z0-9.-]+$/.test(target.serverName))) throw new Error('PROBE_INVALID_SERVER_NAME');
    return kind;
  });
  checkedTls(tls);
  const startedAt = new Date().toISOString();
  const started = performance.now();
  const measurements = [];
  for (const target of targets) {
    const samples = [];
    for (let index = 0; index < iterations; index += 1) {
      const payload = Buffer.alloc(payloadBytes, index % 256);
      samples.push(await sample(target, payload, tls, timeoutMs));
    }
    const passed = samples.filter((entry) => entry.passed);
    const elapsedMs = samples.reduce((sum, entry) => sum + entry.elapsed_ms, 0);
    measurements.push({
      claim_label: '[M]', address: target.address, port: target.port,
      completed_requests: passed.length, failed_requests: samples.length - passed.length,
      round_trip_latency_ms: {
        minimum: passed.length ? Math.min(...passed.map((entry) => entry.elapsed_ms)) : null,
        median: percentile(passed.map((entry) => entry.elapsed_ms), 0.5),
        p95: percentile(passed.map((entry) => entry.elapsed_ms), 0.95)
      },
      application_echo_goodput_bytes_per_second: elapsedMs > 0
        ? passed.reduce((sum, entry) => sum + entry.received_payload_bytes, 0) * 1000 / elapsedMs : 0,
      samples
    });
  }
  return {
    claim_label: '[M]', started_at: startedAt, finished_at: new Date().toISOString(),
    elapsed_ms: performance.now() - started,
    execution_scope: kinds.every((kind) => kind === 'LOOPBACK')
      ? 'LOOPBACK_SINGLE_HOST' : 'APPROVED_PRIVATE_TEST_ADDRESS_NETWORK',
    transport: tls ? 'MUTUAL_TLS_VERIFIED' : 'LOOPBACK_HTTP',
    logical_application_hops: 1,
    physical_network_hops: 'UNMEASURED',
    independent_physical_hosts_verified: 0,
    remote_source_identity: 'SELF_REPORTED_NOT_EXECUTOR_ATTESTED',
    latency_scope: 'CLIENT_REQUEST_ECHO_ROUND_TRIP_INCLUDING_NEW_CONNECTION_AND_TLS_WHEN_ENABLED',
    goodput_scope: 'SUCCESSFUL_ECHO_RESPONSE_PAYLOAD_BYTES_PER_SUM_OF_REQUEST_DURATIONS_NOT_LINK_BANDWIDTH',
    workload: { target_count: targets.length, iterations_per_target: iterations, payload_bytes: payloadBytes, concurrency: 1 },
    passed: measurements.every((entry) => entry.failed_requests === 0),
    measurements
  };
}
