// [EXP] Single-host handoff of opaque digests only.
import assert from "node:assert/strict";
import test from "node:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const hash = v => domainHash("lifepp:scale-lab:reviewed-transfer-test:v1", v);
function setup(t, limit = 8) {
  const dir = mkdtempSync(join(tmpdir(), "reviewed-move-"));
  const path = join(dir, "inbox.sqlite");
  const db = createInbox(path, limit);
  t.after(() => { db.close(); rmSync(dir, { recursive: true, force: true }); });
  const move = (resource, destination = "region-1") => ({ resource, ticket: db.route(resource), destination });
  const row = event => ({ ticket: db.route(event.resource), event });
  const a = hash(0);
  let b = a;
  for (let i = 1; db.route(a).shard === db.route(b).shard; i++) b = hash(i);
  return { db, path, a, b, move, row };
}
const event = (resource, n) => ({
  resource, input: hash(["in", n]), effect: hash(["out", n]), evidence: hash(["body", n])
});

test("[EXP] reviewed handoff requires every committed digest and never fills in a missing one", t => {
  const { db, path, a, b, row, move } = setup(t);
  const x = event(a, 0), y = event(a, 1), z = event(b, 2);
  const first = db.deliverBatch([row(x)]).checkpoint;
  const route = move(a);
  const peer = openInbox(path, first.root);
  try {
    const call = (events, root) => peer.moveReviewedBatchAt([route], events, root);
    assert.throws(() => call([x, y], first.root), /MANIFEST_MISMATCH/);
    assert.deepEqual(db.observeBatch([row(y)], first.root).observations, ["ABSENT"]);
    const second = db.deliverBatchAt([row(y)], first.root).checkpoint;
    const third = db.deliverBatchAt([row(z)], second.root).checkpoint;
    assert.throws(() => call([x, y], second.root), /CHECKPOINT_MISMATCH/);
    assert.throws(() => call([x], third.root), /MANIFEST_MISMATCH/);
    assert.throws(() => call([x, x], third.root), /DUPLICATE_MANIFEST_ROW/);
    assert.throws(() => call([x, y, z], third.root), /MANIFEST_MISMATCH/);
    for (const key of Object.keys(y)) {
      assert.throws(() => call([x, { ...y, [key]: hash("other") }], third.root), /MANIFEST_MISMATCH/);
    }
    assert.deepEqual(db.checkpoint(), third);
    const result = call([y, x], third.root);
    assert.deepEqual(result.tickets, [db.route(a)]);
    assert.equal(result.checkpoint.count, 3);
    assert.equal(db.route(b).generation, 1);
    assert.throws(() => call([x, y], third.root), /CHECKPOINT_MISMATCH/);
    assert.throws(() => call([x, y], result.checkpoint.root), /STALE_WRITER/);
    const reopened = openInbox(path, result.checkpoint.root);
    try {
      assert.deepEqual(reopened.observeBatch([x, y, z].map(row), result.checkpoint.root).observations,
        ["MATCH", "MATCH", "MATCH"]);
    } finally { reopened.close(); }
  } finally { peer.close(); }
});

test("[EXP] a later invalid destination rolls back earlier reviewed moves", t => {
  const { db, a, b, move, row } = setup(t);
  const events = [event(a, 0), event(b, 0)];
  const before = db.deliverBatch(events.map(row)).checkpoint;
  const one = move(a), two = move(b, "region-0");
  assert.throws(() => db.moveReviewedBatchAt([one, two], events, before.root), /SAME_OWNER/);
  assert.throws(() => db.moveReviewedBatchAt([one, one], [events[0]], before.root), /DUPLICATE_SHARD/);
  assert.deepEqual(db.route(a), one.ticket);
  assert.deepEqual(db.route(b), two.ticket);
  assert.deepEqual(db.checkpoint(), before);
});

test("[EXP] malformed manifests are rejected before reading accessors", t => {
  const { db, a, move, row } = setup(t, 2);
  const x = event(a, 1);
  const before = db.deliverBatch([row(x)]).checkpoint;
  let called = false;
  const getter = { ...x, get effect() { called = true; return x.effect; } };
  const accessor = Object.defineProperty([], "0", { enumerable: true, get() { called = true; return x; } });
  for (const entries of [null, [], new Array(1), accessor, [getter], [row(x)], [x, x, x], [{ ...x, ignored: 1 }]]) {
    assert.throws(() => db.moveReviewedBatchAt([move(a)], entries, before.root), /INVALID_BATCH/);
  }
  assert.equal(called, false);
  assert.deepEqual(db.checkpoint(), before);
});

test("[EXP] reading a full manifest does not enlarge the 64 item write limit", t => {
  const { db, a, move, row } = setup(t, 65);
  const entries = Array.from({ length: 65 }, (_, i) => event(a, i));
  const rows = entries.map(row);
  assert.throws(() => db.deliverBatch(rows), /INVALID_BATCH/);
  db.deliverBatch(rows.slice(0, 64));
  const before = db.deliverBatch(rows.slice(64)).checkpoint;
  const after = db.moveReviewedBatchAt([move(a)], entries, before.root);
  assert.equal(after.checkpoint.count, 65);
  assert.equal(after.tickets[0].generation, 2);
  assert.throws(() => db.observeBatch(entries.map(row), after.checkpoint.root), /INVALID_BATCH/);
});
