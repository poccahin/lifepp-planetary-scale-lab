// [EXP] Logical handoffs on one host. No external effects or identities.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const digest = value => domainHash("lifepp:scale-lab:pinned-test:v1", value);
const event = (resource, n) => ({
  resource, input: digest(["input", n]), effect: digest(["effect", n]), evidence: digest(["body", n])
});

function setup(t, limit = 4) {
  const dir = mkdtempSync(join(tmpdir(), "pinned-shards-"));
  const path = join(dir, "inbox.sqlite");
  const db = createInbox(path, limit);
  t.after(() => {
    db.close();
    rmSync(dir, { recursive: true, force: true });
  });
  const move = (resource, destination = "region-1") => ({ resource, ticket: db.route(resource), destination });
  const row = (resource, n) => ({ event: event(resource, n), ticket: db.route(resource) });
  const seen = new Map();
  let alias;
  for (let i = 0; i < 2048 && (!alias || seen.size < 64); i++) {
    const resource = digest(i);
    const { shard } = db.route(resource);
    if (seen.has(shard)) alias = [seen.get(shard), resource];
    else seen.set(shard, resource);
  }
  assert.equal(seen.size, 64);
  const [left, same] = alias;
  const right = [...seen.values()].find(value => value !== left);
  return { db, path, resources: [...seen.values()], left, right, same, move, row };
}

test("[EXP] both write paths compare the full root even when the affected route is unchanged", t => {
  const { db, path, left, right, move, row } = setup(t);
  const first = db.checkpoint();
  const peer = openInbox(path, first.root);
  try {
    const item = row(left, 1), handoff = move(left);
    const after = db.deliverBatchAt([row(right, 2)], first.root).checkpoint;
    assert.deepEqual(db.route(left), handoff.ticket);
    assert.throws(() => peer.deliverBatchAt([item], first.root), /CHECKPOINT_MISMATCH/);
    assert.throws(() => peer.moveBatchAt([handoff], first.root), /CHECKPOINT_MISMATCH/);
    assert.deepEqual(peer.checkpoint(), after);
    assert.deepEqual(peer.observeBatch([item], after.root).observations, ["ABSENT"]);
    const commit = peer.deliverBatchAt([item, item], after.root);
    assert.ok(Object.isFrozen(commit) && Object.isFrozen(commit.checkpoint));
    assert.deepEqual(commit, { claim_label: "[EXP]", recorded: 1, replayed: 1, checkpoint: db.checkpoint() });
    assert.throws(() => peer.deliverBatchAt([item], after.root), /CHECKPOINT_MISMATCH/);
    const replay = db.deliverBatchAt([item], commit.checkpoint.root);
    assert.deepEqual(replay, { ...commit, recorded: 0, replayed: 1 });
  } finally { peer.close(); }
});

test("[EXP] a handoff fences the entire shard and returns ordered tickets after commit", t => {
  const { db, path, left, same, right, move, row } = setup(t);
  const before = db.deliverBatchAt([row(left, 1), row(right, 2)], db.checkpoint().root).checkpoint;
  const hidden = row(same, 3);
  const moves = [move(right, "region-5"), move(left, "region-4")];
  const result = db.moveBatchAt(moves, before.root);
  assert.ok(Object.isFrozen(result) && Object.isFrozen(result.tickets) && Object.isFrozen(result.checkpoint));
  assert.ok(result.tickets.every(Object.isFrozen));
  assert.deepEqual(result, { claim_label: "[EXP]", checkpoint: db.checkpoint(),
    tickets: moves.map(m => ({ ...m.ticket, owner: m.destination, generation: 2 })) });
  assert.equal(result.checkpoint.count, before.count);
  assert.notEqual(result.checkpoint.root, before.root);
  assert.throws(() => db.deliverBatchAt([hidden], result.checkpoint.root), /STALE_WRITER/);
  assert.throws(() => db.moveBatchAt(moves, before.root), /CHECKPOINT_MISMATCH/);
  const reopened = openInbox(path, result.checkpoint.root);
  try {
    const values = [row(left, 1), row(right, 2), row(same, 3)];
    assert.deepEqual(reopened.observeBatch(values, result.checkpoint.root).observations, ["MATCH", "MATCH", "ABSENT"]);
    const returned = reopened.moveBatchAt([move(left, "region-0")], result.checkpoint.root);
    assert.equal(returned.tickets[0].generation, 3);
    assert.throws(() => db.deliverBatchAt([hidden], returned.checkpoint.root), /STALE_WRITER/);
  } finally { reopened.close(); }
});

test("[EXP] a failed member rolls back all migrations and all deliveries", t => {
  const { db, left, right, same, move, row } = setup(t, 2);
  const occupied = row(right, 1);
  const start = db.deliverBatchAt([occupied], db.checkpoint().root).checkpoint;
  for (const [member, error] of [
    [move(same), /DUPLICATE_SHARD/], [move(left), /DUPLICATE_SHARD/],
    [move(right, "region-0"), /SAME_OWNER/],
    [{ ...move(right), ticket: { ...db.route(right), generation: 4 } }, /STALE_WRITER/]
  ]) {
    assert.throws(() => db.moveBatchAt([move(left), member], start.root), error);
    assert.deepEqual(db.checkpoint(), start);
  }
  const conflict = row(right, 1);
  conflict.event.evidence = digest("changed");
  assert.throws(() => db.deliverBatchAt([row(left, 2), conflict], start.root), /BATCH_CONFLICT/);
  assert.throws(() => db.deliverBatchAt([row(left, 2), row(right, 3)], start.root), /INBOX_FULL/);
  assert.deepEqual(db.checkpoint(), start);
});

test("[EXP] pinned calls require a digest and a bounded list of plain records", t => {
  const { db, left, move, row, resources } = setup(t);
  const before = db.checkpoint();
  for (const invalid of [undefined, null, {}, "sha256:0"]) {
    assert.throws(() => db.moveBatchAt([move(left)], invalid), /INVALID_DIGEST/);
    assert.throws(() => db.deliverBatchAt([row(left, 0)], invalid), /INVALID_DIGEST/);
  }
  const item = move(left);
  let calls = 0;
  for (const bad of [[], Array(1), Array(65).fill(item), [{ ...item, extra: 1 }],
    [{ ...item, get destination() { calls++; return "region-2"; } }],
    [{ ...item, ticket: { ...item.ticket, get owner() { calls++; return "region-0"; } } }]]) {
    assert.throws(() => db.moveBatchAt(bad, before.root), /INVALID_BATCH/);
  }
  assert.equal(calls, 0);
  assert.throws(() => db.moveBatchAt([move(left, "region-6")], before.root), /INVALID_REGION/);
  assert.throws(() => db.moveBatchAt([{ ...item, ticket: { ...item.ticket, shard: -0 } }], before.root), /INVALID_TICKET/);
  assert.deepEqual(db.checkpoint(), before);
  const result = db.moveBatchAt(resources.map(r => move(r)), before.root);
  assert.equal(new Set(result.tickets.map(ticket => ticket.shard)).size, 64);
  assert.ok(result.tickets.every(ticket => ticket.generation === 2 && ticket.owner === "region-1"));
  assert.deepEqual(db.checkpoint(), result.checkpoint);
});
