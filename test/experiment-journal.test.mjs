import assert from "node:assert/strict";
import { copyFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { ExperimentJournal } from "../src/experiment/journal.mjs";
import { ExperimentRevocationRegistry, screenRevocation } from "../src/experiment/revocation.mjs";

function workspace(t) {
  const dir = mkdtempSync(join(tmpdir(), "lifepp-experiment-journal-"));
  const connections = new Set();
  t.after(() => {
    for (const connection of connections) connection.close();
    rmSync(dir, { recursive: true, force: true });
  });
  return {
    path: (name) => join(dir, name),
    own(connection) {
      connections.add(connection);
      return connection;
    },
    close(connection) {
      connection.close();
      connections.delete(connection);
    }
  };
}

test("queue fencing, bounded durable outbox and idempotency survive restart", (t) => {
  const lab = workspace(t);
  const path = lab.path("tasks.db");
  let now = 10;
  const options = { maxPending: 1, maxPayloadBytes: 24, leaseMs: 20, now: () => now };
  const a = lab.own(new ExperimentJournal(path, options));
  const b = lab.own(new ExperimentJournal(path, options));
  assert.equal(a.enqueue({ id: "one", payload: { x: 1, y: 2 } }).duplicate, false);
  assert.equal(b.enqueue({ id: "one", payload: { y: 2, x: 1 } }).duplicate, true);
  assert.throws(() => b.enqueue({ id: "one", payload: {} }), /IDEMPOTENCY_CONFLICT/);
  assert.throws(() => b.enqueue({ id: "oversized", payload: "a".repeat(24) }), /PAYLOAD_BUDGET_EXCEEDED/);
  assert.throws(() => b.enqueue({ id: "nonfinite", payload: [NaN] }), /INVALID_JSON_VALUE/);
  assert.throws(() => b.enqueue({ id: "two", payload: {} }), /QUEUE_BACKPRESSURE/);
  const first = a.claim("worker-a");
  assert.equal(b.claim("worker-b"), null);
  now = 9;
  assert.throws(() => a.complete({ ...first, result: "clock-regression" }), /STALE_LEASE/);
  now = first.deadline_ms;
  const second = b.claim("worker-b");
  assert.equal(second.id, first.id);
  assert.equal(second.lease, first.lease + 1);
  assert.throws(() => a.complete({ ...first, result: "stale" }), /STALE_LEASE/);
  assert.throws(() => a.complete({ ...second, worker: first.worker, result: "wrong-worker" }), /STALE_LEASE/);
  assert.equal(b.complete({ ...second, result: null }).duplicate, false);
  assert.equal(a.complete({ ...second, result: null }).duplicate, true);
  assert.throws(() => a.complete({ ...second, result: "different" }), /IDEMPOTENCY_CONFLICT/);
  assert.throws(() => a.enqueue({ id: "two", payload: {} }), /QUEUE_BACKPRESSURE/);
  lab.close(a);
  lab.close(b);

  const reopened = lab.own(new ExperimentJournal(path, options));
  const delivery = reopened.pendingOutbox();
  assert.deepEqual(delivery, [{ claim_label: "[EXP]", id: "one", result: null }]);
  assert.deepEqual(reopened.pendingOutbox(), delivery);
  assert.equal(reopened.ackOutbox("one").duplicate, false);
  assert.equal(reopened.ackOutbox("one").duplicate, true);
  assert.deepEqual(reopened.pendingOutbox(), []);
  reopened.enqueue({ id: "two", payload: {} });
  assert.deepEqual(reopened.counts(), { claim_label: "[EXP]", queued: 1, leased: 0, outbox_pending: 0, completed: 1 });
  assert.equal(reopened.verify().sequence, 6);
});

test("trusted checkpoint suffix replay matches full recomputation and rejects rollback", (t) => {
  const lab = workspace(t);
  const path = lab.path("tasks.db");
  const stale = lab.path("stale.db");
  const copy = lab.path("replica.db");
  const options = { now: () => 1234 };
  let journal = lab.own(new ExperimentJournal(path, options));
  journal.enqueue({ id: "job", payload: { input: 7 } });
  const anchored = journal.checkpoint();
  lab.close(journal);
  copyFileSync(path, stale);

  journal = lab.own(new ExperimentJournal(path, options));
  const lease = journal.claim("worker");
  journal.complete({ ...lease, result: { output: 49 } });
  const full = journal.verify();
  const incremental = journal.verify({ checkpoint: anchored, checkpointRoot: anchored.checkpoint_root, expectedHead: full.journal_root });
  assert.deepEqual(incremental, full);
  assert.throws(() => journal.verify({ checkpoint: anchored }), /CHECKPOINT_TRUST_ANCHOR_REQUIRED/);
  const modified = structuredClone(anchored);
  modified.tasks[0].payload.input = 8;
  assert.throws(() => journal.verify({ checkpoint: modified, checkpointRoot: anchored.checkpoint_root }), /CHECKPOINT_ROOT_MISMATCH/);
  lab.close(journal);
  copyFileSync(path, copy);

  const staleReplica = lab.own(new ExperimentJournal(stale, options));
  assert.throws(() => staleReplica.verify({ checkpoint: full, checkpointRoot: full.checkpoint_root }), /CHECKPOINT_JOURNAL_DIVERGENCE/);
  assert.throws(() => staleReplica.verify({ expectedHead: full.journal_root }), /EXPECTED_HEAD_MISMATCH/);
  const independentConnection = lab.own(new ExperimentJournal(copy, options));
  assert.deepEqual(independentConnection.verify({ expectedHead: full.journal_root }), full);

  const storage = lab.own(new DatabaseSync(copy));
  assert.throws(() => storage.exec("DELETE FROM experiment_events WHERE sequence = 1"), /IMMUTABLE_EVENT/);
  assert.throws(() => storage.exec("UPDATE experiment_events SET body = '{}' WHERE sequence = 1"), /IMMUTABLE_EVENT/);
  storage.exec("UPDATE experiment_tasks SET payload = '{}' WHERE id = 'job'");
  assert.throws(() => independentConnection.verify({ expectedHead: full.journal_root }), /JOURNAL_PROJECTION_DIVERGENCE/);
});

test("SQLite maximum page count causes real SQLITE_FULL and preserves rooted state", (t) => {
  const lab = workspace(t);
  const journal = lab.own(new ExperimentJournal(lab.path("bounded.db"), { maxDatabasePages: 24, maxPayloadBytes: 65_536 }));
  journal.enqueue({ id: "prior", payload: "small" });
  const before = journal.checkpoint();
  assert.throws(() => journal.enqueue({ id: "exhaust", payload: "z".repeat(60 * 1024) }), (error) => error.errcode === 13);
  assert.deepEqual(journal.verify({ expectedHead: before.journal_root }), before);
  const lease = journal.claim("worker");
  assert.equal(lease.id, "prior");
  journal.complete({ ...lease, result: "persisted" });
  assert.equal(journal.pendingOutbox()[0].result, "persisted");
  assert.equal(journal.verify().sequence, 3);
});

test("revocation outage and independent floor prevent old generations after app rollback", (t) => {
  const lab = workspace(t);
  const livePath = lab.path("current-floors.db");
  const stalePath = lab.path("prior-floors.db");
  const subject = "experiment-subject";
  const generation1 = { subject, generation: 1 };
  let registry = lab.own(new ExperimentRevocationRegistry(livePath));
  assert.equal(screenRevocation(generation1, registry).status, "REVOCATION_UNKNOWN");
  assert.equal(registry.advanceFloor(subject, 1), 1);
  assert.deepEqual(screenRevocation(generation1, registry), {
    claim_label: "[EXP]", revocation_check_passed: true, execution_allowed: false, status: "REVOCATION_CURRENT", floor: 1
  });
  lab.close(registry);
  copyFileSync(livePath, stalePath);

  registry = lab.own(new ExperimentRevocationRegistry(livePath));
  assert.equal(registry.advanceFloor(subject, 2), 2);
  assert.equal(registry.advanceFloor(subject, 1), 2);
  const reader = lab.own(new ExperimentRevocationRegistry(livePath, { readOnly: true }));
  assert.equal(screenRevocation(generation1, reader).status, "REVOKED");
  assert.equal(screenRevocation({ subject, generation: 2 }, reader).execution_allowed, false);
  const staleReader = lab.own(new ExperimentRevocationRegistry(stalePath, { readOnly: true }));
  assert.equal(screenRevocation({ ...generation1, minimumObservedFloor: 2 }, staleReader).status, "REVOCATION_ROLLBACK");
  lab.close(reader);
  assert.deepEqual(screenRevocation(generation1, reader), {
    claim_label: "[EXP]", revocation_check_passed: false, execution_allowed: false, status: "REVOCATION_UNAVAILABLE"
  });
});
