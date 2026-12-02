import assert from "node:assert/strict";

const label = "[EXP]";
const checks = new Map([
  ["PROCESS_CRASH_AND_RESTART", (o) => {
    assert.equal(o.exit_signal, "SIGKILL");
    assert.equal(o.process_replaced, true);
    assert.equal(o.leased_task_retained, true);
    positive(o.restart_to_verified_ns);
    matchingRoots(o.pre_crash_checkpoint_root, o.recovery_checkpoint_root);
  }],
  ["APPLICATION_CLOCK_OFFSET", (o, w) => {
    assert.equal(o.clock_scope, "APPLICATION_ONLY");
    positive(w.application_clock_offset_ms);
    positive(w.lease_ms);
    assert.ok(w.application_clock_offset_ms >= w.lease_ms);
    assert.deepEqual(o.injected_offsets_ms, [w.application_clock_offset_ms, -w.application_clock_offset_ms]);
    positive(o.prior_lease);
    assert.equal(o.recovered_lease, o.prior_lease + 1);
    assert.equal(o.stale_completion.code, "STALE_LEASE");
    assert.deepEqual(o.completion_receipts, [{ claim_label: label, id: "crash-task", result: "recovered" }]);
  }],
  ["LOCAL_TCP_PARTITION", (o) => {
    assert.equal(o.injector, "PEER_SOCKET_DESTROY_BEFORE_HANDLER");
    assert.equal(o.transport_failure.code, "ECONNRESET");
    assert.equal(o.rejected_connections, 1);
    matchingRoots(o.journal_root);
  }],
  ["LOST_ACK_AND_DUPLICATE_DELIVERY", (o) => {
    assert.equal(o.injector, "PEER_SOCKET_DESTROY_AFTER_HANDLER");
    assert.equal(o.transport_failure.code, "ECONNRESET");
    assert.equal(o.dropped_acks, 1);
    assert.equal(o.journal_sequence_delta, 1);
    receipt(o.retry_receipt, "retry-after-ack-loss", true);
  }],
  ["REORDERED_DELIVERY", (o) => {
    assert.deepEqual(o.producer_order, ["sequence-1", "sequence-2"]);
    assert.deepEqual(o.delivered_order, [...o.producer_order].reverse());
    assert.deepEqual(o.claim_order, o.delivered_order);
    assert.equal(o.completion_receipts.length, o.delivered_order.length);
    for (const [index, id] of o.delivered_order.entries()) receipt(o.completion_receipts[index], id);
  }],
  ["DATABASE_WRITER_UNAVAILABLE", (o) => {
    assert.deepEqual(o.sqlite_error, { status: 503, sqlite_primary_code: 5 });
    matchingRoots(o.storage_checkpoint_root_before, o.storage_checkpoint_root_after_failed_write);
    receipt(o.receipt_after_unlock, "write-while-locked");
  }],
  ["DATABASE_PAGE_QUOTA_EXHAUSTION", (o, w) => {
    assert.equal(o.storage_scope, "SQLITE_PAGE_QUOTA");
    positive(o.page_limit);
    positive(o.attempted_payload_bytes);
    assert.equal(o.page_limit, w.database_max_pages);
    assert.equal(o.attempted_payload_bytes, w.quota_attempt_bytes);
    assert.equal(o.sqlite_primary_code, 13);
    matchingRoots(o.checkpoint_root_before, o.checkpoint_root_after_failed_write);
    receipt(o.receipt_after_rejection, "within-quota");
  }],
  ["REGIONAL_STAND_IN_OUTAGE", (o) => {
    assert.equal(o.scope, "TWO_ISOLATED_PROCESSES_ONE_HOST");
    assert.equal(o.exit_signal, "SIGKILL");
    assert.equal(o.stopped_endpoint.code, "ECONNREFUSED");
    receipt(o.healthy_stand_in_receipt, "stand-in-only");
    matchingRoots(o.primary_checkpoint_root_before, o.primary_checkpoint_root_after);
  }],
  ["CHECKPOINT_AND_REPLAY", (o) => {
    positive(o.trusted_sequence);
    positive(o.final_sequence);
    assert.ok(o.final_sequence > o.trusted_sequence);
    matchingRoots(o.journal_root);
    assert.equal(o.copied_db_verifier_scope, "SEPARATE_PROCESS_ONE_HOST");
    matchingRoots(o.full_checkpoint_root, o.incremental_checkpoint_root, o.copied_db_checkpoint_root);
  }]
]);

function positive(value) {
  assert.ok(Number.isSafeInteger(value) && value > 0);
}

function matchingRoots(first, ...rest) {
  assert.match(first, /^sha256:[0-9a-f]{64}$/);
  for (const root of rest) assert.equal(root, first);
}

function receipt(actual, id, duplicate = false) {
  assert.deepEqual(actual, { claim_label: label, id, duplicate });
}

export function verifyFaultObservations(results, workload) {
  assert.equal(workload.claim_label, label);
  assert.equal(workload.transport, "HTTP_OVER_LOOPBACK_TCP");
  assert.equal(workload.storage, "SQLITE_WAL_FULL_SYNC");
  assert.equal(workload.scope, "OWNED_CHILD_PROCESSES_ONE_HOST");
  assert.deepEqual(results.map(({ scenario }) => scenario), [...checks.keys()]);
  for (const result of results) {
    assert.equal(result.claim_label, label);
    assert.equal(result.observed.claim_label, label);
    assert.equal(result.passed, true);
    positive(result.elapsed_ns);
    checks.get(result.scenario)(result.observed, workload);
  }
  matchingRoots(results[0].observed.pre_crash_checkpoint_root, results.at(-1).observed.trusted_checkpoint_root);
  matchingRoots(results.at(-2).observed.primary_checkpoint_root_after, results.at(-1).observed.full_checkpoint_root);
}
