// [EXP] Opaque local markers only. No issuer, execution or external service.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, existsSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, createFencedInbox, openInbox, reconcileInboxAt,
  reconcileRetirementAt, reconciliationRoot } from "../src/resource-inbox.mjs";

const hash = x => domainHash("lifepp:scale-lab:retire-test:v1", x);
const a = hash("A"), b = hash("B"), stop = hash("stop"), other = hash("different");
const event = (resource, id) => ({ resource, input: hash([id, 1]), effect: hash([id, 2]), evidence: hash([id, 3]) });
const one = event(a, 1), two = event(a, 2);
function paths(t) {
  const dir = mkdtempSync(join(tmpdir(), "inbox-cells-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return name => join(dir, name);
}
function denied(value) {
  assert.equal(value.claim_label, "[EXP]");
  for (const k of ["retryAuthorized", "executionAuthorized", "productionAuthorized"]) assert.equal(value[k], false);
}

test("[EXP] a retirement uses no queue capacity, even before the first message", t => {
  const path = paths(t)("db");
  const db = createFencedInbox(path, 1, [a, b]);
  const x = db.route(a), y = db.route(b);
  let before, after;
  try {
    assert.equal(db.deliver(y, event(b, 1)), "RECORDED");
    before = db.checkpoint();
    assert.equal(reconcileRetirementAt(path, a, stop, before.root).observation, "UNKNOWN");
    after = db.retire(a, stop);
    denied(after);
    assert.equal(after.checkpoint.count, 1);
    assert.notEqual(before.root, after.checkpoint.root);
    assert.throws(() => db.deliver(x, one), /RESOURCE_RETIRED/);
    assert.throws(() => db.deliver(y, event(b, 2)), /INBOX_FULL/);
    assert.throws(() => db.retire(a, other), /STOP_CONFLICT/);
    assert.deepEqual(db.retire(a, stop), { ...after, status: "REPLAY" });
  } finally { db.close(); }
  assert.throws(() => openInbox(path), /INVALID_DIGEST/);
  assert.throws(() => openInbox(path, before.root), /CHECKPOINT_MISMATCH/);
  const result = reconcileRetirementAt(path, a, stop, before.root);
  denied(result);
  assert.equal(result.observation, "MATCH");
  assert.deepEqual(result.checkpoint, after.checkpoint);
  assert.throws(() => reconcileRetirementAt(path, b, stop, before.root), /CHECKPOINT_MISMATCH/);
  assert.throws(() => reconcileRetirementAt(path, a, other, before.root), /STOP_CONFLICT/);
  assert.throws(() => reconcileRetirementAt(path, a, stop, after.checkpoint.root), /CHECKPOINT_MISMATCH/);
});

test("[EXP] one stopped resource rolls back its batch without stopping a co-resident resource", t => {
  const path = paths(t)("db");
  const shard = name => domainHash("lifepp:scale-lab:resource-inbox:v1:shard", name).slice(7, 15);
  const index = name => parseInt(shard(name), 16) % 64;
  const sibling = Array.from({ length: 2048 }, (_, n) => hash(n)).find(r => index(r) === index(a));
  assert.ok(sibling);
  const db = createFencedInbox(path, 4, [a, sibling]);
  try {
    const ticket = db.route(a), otherEvent = event(sibling, 2);
    assert.deepEqual(ticket, db.route(sibling));
    assert.equal(db.deliver(ticket, one), "RECORDED");
    const before = db.checkpoint();
    const { checkpoint } = db.retire(a, stop);
    const invalid = [otherEvent, two].map(event => ({ ticket, event }));
    assert.throws(() => db.deliverBatch(invalid), /RESOURCE_RETIRED/);
    assert.throws(() => db.deliverBatchAt(invalid, checkpoint.root), /RESOURCE_RETIRED/);
    assert.throws(() => db.deliverBatchAt(invalid, before.root), /CHECKPOINT_MISMATCH/);
    assert.deepEqual(db.checkpoint(), checkpoint);
    assert.deepEqual(db.observeBatch(invalid, checkpoint.root).observations, ["ABSENT", "ABSENT"]);
    assert.equal(db.deliver(ticket, otherEvent), "RECORDED");
    const step = db.moveReviewedBatchAt([{ ticket, resource: a, destination: "region-4" }],
      [one, otherEvent], db.checkpoint().root);
    const [moved] = step.tickets;
    assert.throws(() => db.deliver(moved, two), /RESOURCE_RETIRED/);
    assert.equal(db.deliver(moved, otherEvent), "REPLAY");
    assert.equal(db.retire(a, stop).status, "REPLAY");
    assert.throws(() => reconcileRetirementAt(path, a, stop, before.root), /CHECKPOINT_MISMATCH/);
    assert.equal(db.deliver(moved, event(sibling, 3)), "RECORDED");
  } finally { db.close(); }
});

test("[EXP] a delivery cannot reconcile across an already closed marker", t => {
  const make = paths(t), path = make("db");
  const left = createFencedInbox(path, 2, [a, b]);
  const right = createFencedInbox(make("empty"), 2, [b, a]);
  try {
    assert.deepEqual(left.checkpoint(), right.checkpoint());
    const ticket = left.route(a);
    left.deliver(ticket, one);
    const post = left.retire(a, stop).checkpoint;
    const pre = right.retire(a, stop).checkpoint;
    const plan = [{ ticket, event: one, prior: "ABSENT" }];
    const root = reconciliationRoot(plan, pre.root, post.root);
    assert.throws(() => reconcileInboxAt(path, plan, pre.root, post.root, root), /RESOURCE_RETIRED/);
    assert.throws(() => right.reconcileBatchAt(plan, pre.root, post.root, root), /RESOURCE_RETIRED/);
    const items = [{ ticket, event: one, prior: "MATCH" },
      { ticket: left.route(b), event: event(b, 1), prior: "ABSENT" }];
    const next = left.deliverBatchAt(items.map(({ ticket, event }) => ({ ticket, event })), post.root);
    const key = reconciliationRoot(items, post.root, next.checkpoint.root);
    assert.equal(reconcileInboxAt(path, items, post.root, next.checkpoint.root, key).observation, "MATCH");
  } finally { left.close(); right.close(); }
});

test("[EXP] fixed roster and control identity cannot be replaced on reopen", t => {
  const make = paths(t), path = make("db");
  const zero = "sha256:" + "0".repeat(64);
  for (const list of [[], [a, a], [zero], ["A"], [a, , b], Array(4097).fill(b)]) {
    assert.throws(() => createFencedInbox(path, 2, list));
    assert.equal(existsSync(path), false);
  }
  const left = createFencedInbox(path, 2, [a]), right = createFencedInbox(make("other"), 2, [b]);
  const plain = createInbox(make("plain"), 2);
  try {
    assert.notDeepEqual(left.checkpoint(), right.checkpoint());
    assert.notDeepEqual(left.checkpoint(), plain.checkpoint());
    const initial = left.checkpoint();
    assert.throws(() => left.retire(b, stop), /UNREGISTERED_RESOURCE/);
    assert.throws(() => left.retire(a, zero), /EMPTY_DIGEST/);
    assert.throws(() => left.deliver(left.route(b), event(b, 1)), /UNREGISTERED_RESOURCE/);
    assert.deepEqual(left.checkpoint(), initial);
    assert.throws(() => reconcileRetirementAt(make("plain"), a, stop, plain.checkpoint().root),
      /FENCED_INBOX_REQUIRED/);
    const inspect = new DatabaseSync(path);
    try {
      const insert = inspect.prepare("INSERT INTO messages VALUES(?,?,?,?)");
      assert.throws(() => insert.run(...Object.values(event(b, 1))), /UNREGISTERED_RESOURCE/);
      const frozen = left.retire(a, stop).checkpoint;
      assert.throws(() => insert.run(...Object.values(one)), /RESOURCE_RETIRED/);
      assert.deepEqual(left.checkpoint(), frozen);
      inspect.exec("DROP TRIGGER fence_delivery");
      assert.throws(() => left.checkpoint(), /INVALID_FENCES/);
      assert.throws(() => openInbox(path, frozen.root), /INVALID_FENCES/);
    } finally { inspect.close(); }
  } finally { left.close(); right.close(); plain.close(); }
});
