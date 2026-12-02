import test from 'node:test';
import assert from 'node:assert/strict';
import { authorizeAddress, runProbe, startProbeServer } from '../src/network-probe/probe.mjs';

test('two loopback nodes return verified echo payloads and honest one-host measurements', async (t) => {
  const left = await startProbeServer();
  const right = await startProbeServer();
  t.after(async () => { await left.close(); await right.close(); });
  const result = await runProbe({
    targets: [left, right].map(({ address, port }) => ({ address, port })),
    iterations: 3, payloadBytes: 8192, timeoutMs: 1000
  });
  assert.equal(result.passed, true);
  assert.equal(result.execution_scope, 'LOOPBACK_SINGLE_HOST');
  assert.equal(result.independent_physical_hosts_verified, 0);
  assert.equal(result.logical_application_hops, 1);
  assert.equal(result.physical_network_hops, 'UNMEASURED');
  assert.equal(result.transport, 'LOOPBACK_HTTP');
  assert.equal(result.measurements.length, 2);
  for (const measurement of result.measurements) {
    assert.equal(measurement.completed_requests, 3);
    assert.equal(measurement.failed_requests, 0);
    assert.ok(measurement.round_trip_latency_ms.minimum > 0);
    assert.ok(measurement.application_echo_goodput_bytes_per_second > 0);
    assert.ok(measurement.samples.every((entry) => entry.received_payload_bytes === 8192));
  }
  assert.notEqual(result.measurements[0].samples[0].server_instance, result.measurements[1].samples[0].server_instance);
});

test('public addresses, DNS targets, IPv6 and wildcard allowlists cannot reach the network', async () => {
  for (const address of ['8.8.8.8', 'example.com', '::1', '0.0.0.0']) {
    await assert.rejects(runProbe({ targets: [{ address, port: 443 }] }), /PROBE_(PUBLIC_OR_UNSUPPORTED_ADDRESS|LITERAL_IPV4_REQUIRED)/);
  }
  assert.throws(() => authorizeAddress('10.1.2.3', { approvedTestNodes: true, allowedAddresses: ['10.*'] }), /APPROVED_PRIVATE_ADDRESS_REQUIRED/);
});

test('private test nodes require explicit approval, exact address and complete mTLS material', () => {
  assert.throws(() => authorizeAddress('10.1.2.3'), /APPROVED_PRIVATE_ADDRESS_REQUIRED/);
  assert.throws(() => authorizeAddress('10.1.2.3', {
    approvedTestNodes: true, allowedAddresses: ['10.1.2.4']
  }), /APPROVED_PRIVATE_ADDRESS_REQUIRED/);
  assert.throws(() => authorizeAddress('10.1.2.3', {
    approvedTestNodes: true, allowedAddresses: ['10.1.2.3']
  }), /APPROVED_MTLS_MATERIAL_REQUIRED/);
  assert.throws(() => authorizeAddress('10.1.2.3', {
    approvedTestNodes: true, allowedAddresses: ['10.1.2.3', '8.8.8.8'], tls: { ca: 'x', cert: 'x', key: 'x' }
  }), /PUBLIC_OR_UNSUPPORTED_ADDRESS/);
});

test('a server quota exhaustion is a failed measurement, not a passing throughput claim', async (t) => {
  const server = await startProbeServer({ maxRequests: 1 });
  t.after(() => server.close());
  const result = await runProbe({ targets: [server], iterations: 2, timeoutMs: 500 });
  assert.equal(result.passed, false);
  assert.equal(result.measurements[0].completed_requests, 1);
  assert.equal(result.measurements[0].failed_requests, 1);
});

test('unexpected peer source binding fails even if the bytes echo correctly', async (t) => {
  const server = await startProbeServer();
  t.after(() => server.close());
  const result = await runProbe({
    targets: [{ ...server, expectedBuildRoot: `sha256:${'0'.repeat(64)}` }], iterations: 1, timeoutMs: 500
  });
  assert.equal(result.passed, false);
  assert.equal(result.measurements[0].samples[0].error, 'PROBE_ECHO_OR_BUILD_IDENTITY_MISMATCH');
});

test('payload, request, duplicate-target and total waiting budgets are bounded before I/O', async () => {
  const target = { address: '127.0.0.1', port: 1 };
  await assert.rejects(runProbe({ targets: [target], payloadBytes: 256 * 1024 + 1 }), /INVALID_PAYLOAD_BYTES/);
  await assert.rejects(runProbe({ targets: [target], iterations: 129 }), /INVALID_ITERATIONS/);
  await assert.rejects(runProbe({ targets: [target, target] }), /DUPLICATE_TARGET/);
  await assert.rejects(runProbe({ targets: [target], iterations: 128, timeoutMs: 10000 }), /TOTAL_TIMEOUT_BUDGET_LIMIT/);
});
