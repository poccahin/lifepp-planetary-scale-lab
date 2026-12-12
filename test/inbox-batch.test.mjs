// [EXP] Local opaque-digest inbox only. No identities, grants or execution.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const digest = value => domainHash("lifepp:scale-lab:inbox-test:v1", value);
const left = digest("r"), right = digest("another-resource");
const message = (resource, n) => ({
  resource, input: digest("input-" + n), effect: digest("effect-" + n), evidence: digest("body-" + n)
});
const row = (db, event) => ({ ticket: db.route(event.resource), event });

function inbox(t, limit = 8) {
  const directory = mkdtempSync(join(tmpdir(), "inbox-batch-"));
  const path = join(directory, "batch.sqlite");
  const handles = new Set();
  t.after(() => {
    for (const db of handles) db.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const db = createInbox(path, limit);
  handles.add(db);
  assert.notEqual(db.route(left).shard, db.route(right).shard);
  return {
    db,
    close() { db.close(); handles.delete(db); },
    reopen(root) {
      const other = openInbox(path, root);
      handles.add(other);
      return other;
    }
  };
}

function accept(db, rows, recorded, replayed) {
  const result = db.deliverBatch(rows);
  assert.ok(Object.isFrozen(result));
  assert.ok(Object.isFrozen(result.checkpoint));
  assert.deepEqual(result, { claim_label: "[EXP]", recorded, replayed, checkpoint: db.checkpoint() });
  return result.checkpoint;
}

function reject(db, rows, error) {
  const before = db.checkpoint();
  assert.throws(() => db.deliverBatch(rows), error);
  assert.deepEqual(db.checkpoint(), before);
}

test("[EXP] observations require a retained root and current routes even on an already open reader", t => {
  const { db, reopen } = inbox(t);
  const a = row(db, message(left, 0)), b = row(db, message(right, 0));
  const before = db.checkpoint();
  const reader = reopen(before.root);
  const after = accept(db, [a], 1, 0);
  assert.throws(() => reader.observeBatch([a]), /INVALID_DIGEST/);
  assert.throws(() => reader.observeBatch([a], before.root), /CHECKPOINT_MISMATCH/);
  const moved = db.move(left, a.ticket, "region-1");
  const current = db.move(left, moved, a.ticket.owner);
  const tip = db.checkpoint();
  assert.throws(() => reader.observeBatch([b, a], after.root), /CHECKPOINT_MISMATCH/);
  assert.throws(() => reader.observeBatch([b, a], tip.root), /STALE_WRITER/);
  const fresh = { ...a, ticket: current };
  const changed = { ...b, event: { ...b.event, evidence: digest("other") } };
  const cross = { ...fresh, event: { ...a.event, effect: digest("changed") } };
  const observed = reader.observeBatch([b, fresh, b, changed, cross], tip.root);
  assert.deepEqual(observed, { claim_label: "[EXP]", checkpoint: tip,
    observations: ["ABSENT", "MATCH", "ABSENT", "ABSENT", "CONFLICT"] });
  assert.ok([observed, observed.observations, observed.checkpoint].every(Object.isFrozen));
  assert.throws(() => reader.observeBatch(Array(65).fill(b), tip.root), /INVALID_BATCH/);
  assert.deepEqual(db.checkpoint(), tip);
});

test("[EXP] the last conflict rolls back new rows in both shards, including in-batch conflicts", t => {
  const { db, reopen } = inbox(t);
  const first = message(left, 0), other = message(right, 0), next = message(left, 1);
  const original = db.checkpoint();
  for (const bad of [
    { ...first, evidence: digest("different") },
    { ...first, input: digest("different") },
    { ...first, effect: digest("different") },
    { ...first, effect: next.effect }
  ]) {
    reject(db, [first, other, next, bad].map(event => row(db, event)), /BATCH_CONFLICT/);
    assert.deepEqual(db.checkpoint(), original);
  }
  assert.equal(db.deliver(db.route(left), first), "RECORDED");
  const committed = db.checkpoint();
  const reader = reopen(committed.root);
  for (const bad of [{ ...first, input: next.input }, { ...first, effect: next.effect }]) {
    reject(db, [message(left, 2), other, bad].map(event => row(db, event)), /BATCH_CONFLICT/);
    assert.deepEqual(reader.checkpoint(), committed);
  }
  assert.equal(accept(reader, [row(reader, next), row(reader, other)], 2, 0).count, 3);
});

test("[EXP] an old ticket fences even an exact replay after owner ABA and rolls back the other shard", t => {
  const { db, reopen } = inbox(t);
  const prior = row(db, message(left, 0)), independent = row(db, message(right, 0));
  const saved = accept(db, [prior], 1, 0);
  const mover = reopen(saved.root);
  const moved = mover.move(left, prior.ticket, "region-2");
  reject(db, [independent, prior], /STALE_WRITER/);
  const restored = mover.move(left, moved, prior.ticket.owner);
  assert.equal(restored.owner, prior.ticket.owner);
  assert.equal(restored.generation, prior.ticket.generation + 2);
  assert.notEqual(db.checkpoint().root, saved.root);
  reject(db, [independent, prior], /STALE_WRITER/);
  reject(db, [independent, { ticket: moved, event: message(left, 1) }], /STALE_WRITER/);
  reject(db, [{ ticket: independent.ticket, event: prior.event }], /STALE_WRITER/);
  const tip = accept(db, [independent, { ticket: restored, event: prior.event }], 1, 1);
  assert.deepEqual(mover.checkpoint(), tip);
  assert.equal(tip.count, 2);
});

test("[EXP] capacity counts distinct rows, survives close, and never evicts replays or conflicts", t => {
  const { db, close, reopen } = inbox(t, 2);
  const a = row(db, message(left, 0)), b = row(db, message(right, 0)), c = row(db, message(left, 1));
  const one = accept(db, [a, a, structuredClone(a)], 1, 2);
  reject(db, [a, b, b, c], /INBOX_FULL/);
  const full = accept(db, [b, a, b, a], 1, 3);
  assert.equal(full.count, 2);
  close();
  assert.throws(() => reopen(one.root), /CHECKPOINT_MISMATCH/);
  const recovered = reopen(full.root);
  assert.deepEqual(accept(recovered, [b, a, b], 0, 3), full);
  reject(recovered, [a, b, c], /INBOX_FULL/);
  const conflict = { ...a.event, evidence: digest("changed") };
  reject(recovered, [b, row(recovered, conflict)], /BATCH_CONFLICT/);
  assert.equal(recovered.deliver(a.ticket, a.event), "REPLAY");
  assert.equal(recovered.deliver(a.ticket, conflict), "CONFLICT");
  assert.throws(() => recovered.deliver(c.ticket, c.event), /INBOX_FULL/);
  assert.deepEqual(recovered.checkpoint(), full);
});

test("[EXP] 64-entry permutations, all-retries and single deliveries converge to the same root", t => {
  const { db: a } = inbox(t, 64), { db: b } = inbox(t, 64), { db: single } = inbox(t, 64);
  const events = Array.from({ length: 64 }, (_, i) => message(i % 2 ? right : left, Math.floor(i / 2)));
  const rows = events.map(event => row(a, event));
  const forward = accept(a, Object.freeze(rows), 64, 0);
  const reverse = accept(b, [...events].reverse().map(event => row(b, event)), 64, 0);
  assert.deepEqual(forward, reverse);
  assert.equal(forward.count, 64);
  assert.deepEqual(accept(a, [...rows.slice(31), ...rows.slice(0, 31)], 0, 64), forward);
  for (const event of events) assert.equal(single.deliver(single.route(event.resource), event), "RECORDED");
  assert.deepEqual(single.checkpoint(), forward);
  assert.deepEqual(accept(single, rows, 0, 64), forward);
});

test("[EXP] strict arrays, envelopes, tickets and opaque events reject extensions without reading getters", t => {
  const { db } = inbox(t);
  const a = row(db, message(left, 0)), b = row(db, message(right, 0));
  let reads = 0;
  const accessor = (target, field) => Object.defineProperty(target, field, {
    enumerable: true, get() { reads++; throw new Error("getter executed"); }
  });
  const sparse = [a, , b];
  for (const invalid of [
    null, {}, [], Array(65).fill(a), sparse, [a, undefined], [a, null], [a, { event: b.event }],
    Object.assign([a], { extra: true }), Object.assign([a], { [Symbol("extra")]: 0 }),
    accessor([a, b], "1"), accessor([a], Symbol.iterator),
    [a, { ...b, extra: true }], [a, Object.defineProperty({ ...b }, "extra", { value: true })],
    [a, accessor({ ...b }, "ticket")], [a, accessor({ ...b }, "event")],
    [a, { ...b, ticket: accessor({ ...b.ticket }, "generation") }],
    [a, { ...b, event: accessor({ ...b.event }, "effect") }],
    ...[{ extra: true }, { claim_label: "[SIM]" }, { owner: "region-99" }, { generation: 0 },
      { generation: 1.5 }, { shard: -1 }, { shard: 64 }].map(edit =>
      [a, { ...b, ticket: { ...b.ticket, ...edit } }]),
    ...[{ extra: true }, { [Symbol("extra")]: true }, { input: null }, { effect: true },
      { resource: "invalid" }, { evidence: b.event.evidence.toUpperCase() }].map(edit =>
      [a, { ...b, event: { ...b.event, ...edit } }])
  ]) reject(db, invalid, /INVALID/);
  assert.equal(reads, 0);
  assert.equal(accept(db, [a, b], 2, 0).count, 2);
});
