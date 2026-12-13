// [EXP] Local, opaque digests only. Compute both checkpoints and the retained
// plan independently of the SQLite review and recovery implementations.
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, createFencedInbox, openInbox, fencedHandoffRoot,
  reviewFencedHandoff, reconcileFencedHandoffAt } from "../src/resource-inbox.mjs";

const domain = "lifepp:scale-lab:resource-inbox:v1";
const hash = value => domainHash("lifepp:scale-lab:fenced-handoff-test:v1", value);
const shard = r => parseInt(domainHash(domain + ":shard", r).slice(7, 15), 16) % 64;
const zero = "sha256:" + "0".repeat(64);
const flags = { claim_label: "[EXP]", executionAuthorized: false, retryAuthorized: false, productionAuthorized: false };
const event = (resource, n) => ({
  resource, input: hash(["input", n]), effect: hash(["effect", n]), evidence: hash(["evidence", n])
});
const cell = (resource, stop = null) => ({ resource, stop });
const move = (db, resource, destination) => ({ resource, destination, ticket: db.route(resource) });
const order = rows => [...rows].sort((x, y) => Buffer.compare(
  Buffer.from(x.resource + (x.input ?? "")), Buffer.from(y.resource + (y.input ?? ""))));
const pin = ({ beforeRoot, afterRoot, moves, messages, controls }) => domainHash(domain + ":fenced-handoff",
  { beforeRoot, afterRoot, moves, messages: order(messages), controls: order(controls) });

function checkpoint(limit, rows, cells, moves = []) {
  const routes = Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 }));
  for (const { resource, destination } of moves) {
    const route = routes[shard(resource)];
    route.owner = destination;
    route.generation++;
  }
  const messages = order(rows);
  const fences = order(cells).map(({ resource, stop }) => ({ resource, stop: stop ?? zero }));
  return { claim_label: "[EXP]", count: rows.length,
    root: domainHash(domain + ":fenced-checkpoint", { limit, routes, messages, fences }) };
}

function setup(t, registered, limit = 8) {
  const dir = mkdtempSync(join(tmpdir(), "fenced-handoff-"));
  const path = join(dir, "inbox.sqlite");
  const db = registered ? createFencedInbox(path, limit, registered) : createInbox(path, limit);
  const handles = [db];
  function close() { while (handles.length) handles.pop().close(); }
  t.after(() => { close(); rmSync(dir, { recursive: true, force: true }); });
  function open(root) {
    const fresh = openInbox(path, root);
    handles.push(fresh);
    return fresh;
  }
  return { db, path, close, open };
}

// The first four share shard 47. The last two are on shards 17 and 48.
const [a, sibling, idle, unregistered, b, outside] = [0, 69, 85, 89, 1, 2].map(hash);
const stop = hash("retired"), quiet = hash("quiet");
const x = event(a, 1), y = event(sibling, 1), z = event(outside, 2);
const roster = [a, sibling, idle, b, outside];

function sample(t) {
  const f = setup(t, roster), { db } = f;
  assert.deepEqual([a, sibling, idle, unregistered, b, outside].map(shard), [47, 47, 47, 47, 17, 48]);
  db.deliverBatch([x, y, z].map(event => ({ event, ticket: db.route(event.resource) })));
  db.retire(a, stop);
  db.retire(idle, quiet);
  const moves = [move(db, a, "region-3"), move(db, b, "region-5")];
  const controls = [cell(a, stop), cell(sibling), cell(idle, quiet), cell(b)];
  const inventory = { moves, messages: [x, y], controls };
  const all = [...controls, cell(outside)];
  const before = checkpoint(8, [x, y, z], all);
  const after = checkpoint(8, [x, y, z], all, moves);
  assert.deepEqual(db.checkpoint(), before);
  const plan = { ...inventory, beforeRoot: before.root, afterRoot: after.root };
  return { ...f, inventory, plan, before, after, planRoot: pin(plan) };
}

function observe(f, observation, expected) {
  const result = reconcileFencedHandoffAt(f.path, f.plan, f.planRoot);
  assert.deepEqual(result, { ...flags, observation, checkpoint: expected, planRoot: f.planRoot });
}

test("[EXP] exact selected shards, idle cells and opaque messages survive a cold handoff", t => {
  const f = sample(t), { db, path, inventory, before, after, plan, planRoot } = f;
  const watcher = new DatabaseSync(path, { readOnly: true });
  const version = () => watcher.prepare("PRAGMA data_version").get().data_version;
  try {
    const initial = version();
    const review = reviewFencedHandoff(path, inventory, before.root);
    assert.equal(review.afterRoot, after.root);
    assert.equal(review.planRoot, planRoot);
    for (const [key, value] of Object.entries(flags)) assert.equal(review[key], value);
    assert.equal(fencedHandoffRoot(plan), planRoot);
    observe(f, "UNKNOWN", before);
    assert.equal(version(), initial);
    const tickets = plan.moves.map(({ ticket, destination }) =>
      ({ ...ticket, owner: destination, generation: ticket.generation + 1 }));
    const moved = db.moveFencedBatchAt(plan, planRoot);
    assert.deepEqual(moved, { ...flags, status: "MOVED", checkpoint: after, tickets, planRoot });
    const changed = version();
    assert.notEqual(changed, initial);
    observe(f, "MATCH", after);
    assert.equal(version(), changed);
    assert.throws(() => db.moveFencedBatchAt(plan, planRoot));
    assert.throws(() => db.deliver(plan.moves[0].ticket, y));
    assert.deepEqual(db.checkpoint(), after);
  } finally { watcher.close(); }
  f.close();
  observe(f, "MATCH", after);
  const cold = f.open(after.root);
  assert.deepEqual(cold.route(a), cold.route(sibling));
  assert.equal(cold.route(outside).generation, 1);
  for (const e of [x, y, z]) assert.equal(cold.deliver(cold.route(e.resource), e), "REPLAY");
  for (const r of [a, idle]) assert.throws(() => cold.deliver(cold.route(r), event(r, 3)));
  assert.equal(cold.retire(idle, quiet).status, "REPLAY");
  assert.throws(() => cold.retire(a, quiet));
  for (const field of ["input", "effect", "evidence"]) {
    assert.equal(cold.deliver(cold.route(sibling), { ...y, [field]: hash("changed") }), "CONFLICT");
  }
  assert.deepEqual(cold.checkpoint(), after);
  assert.equal(cold.deliver(cold.route(sibling), event(sibling, 3)), "RECORDED");
  assert.throws(() => reconcileFencedHandoffAt(path, plan, planRoot));
});

test("[EXP] field order and inventory order are immaterial but move order is pinned", t => {
  const f = sample(t), { db, path, plan, inventory, before, after, planRoot } = f;
  const fields = object => Object.fromEntries(Object.entries(object).reverse());
  const equivalent = {
    controls: inventory.controls.map(fields).reverse(),
    messages: inventory.messages.map(fields).reverse(),
    moves: inventory.moves.map(m => fields({ ...m, ticket: fields(m.ticket) }))
  };
  const reordered = fields({ ...plan, ...equivalent });
  assert.equal(fencedHandoffRoot(reordered), planRoot);
  assert.equal(reviewFencedHandoff(path, equivalent, before.root).planRoot, planRoot);
  const reversed = { ...plan, moves: [...plan.moves].reverse() };
  const alternate = reviewFencedHandoff(path, { ...inventory, moves: reversed.moves }, before.root);
  assert.equal(alternate.afterRoot, after.root);
  assert.equal(alternate.planRoot, pin(reversed));
  assert.notEqual(alternate.planRoot, planRoot);
  assert.throws(() => db.moveFencedBatchAt(reversed, planRoot));
  assert.throws(() => reconcileFencedHandoffAt(path, reversed, planRoot));
  assert.deepEqual(db.checkpoint(), before);
  assert.deepEqual(db.moveFencedBatchAt(reordered, planRoot).checkpoint, after);
  assert.throws(() => reconcileFencedHandoffAt(path, reversed, planRoot));
  observe(f, "MATCH", after);
});

// Even a separately recomputed plan digest cannot make an incomplete or
// contradictory description of the actual selected shards valid.
function reject(f, inventory) {
  const { path, db, plan, before } = f;
  const candidate = { ...plan, ...inventory };
  const supplied = pin(candidate);
  assert.throws(() => reviewFencedHandoff(path, inventory, before.root));
  assert.throws(() => db.moveFencedBatchAt(candidate, supplied));
  assert.throws(() => reconcileFencedHandoffAt(path, candidate, supplied));
  assert.deepEqual(db.checkpoint(), before);
}

test("[EXP] missing, additional, duplicate and changed controls fail before and after a move", t => {
  const f = sample(t), { inventory, path, plan } = f;
  const cells = inventory.controls;
  const cases = [
    ...cells.map((_, i) => cells.filter((_, j) => j !== i)),
    [...cells, cells[0]], [...cells, cell(outside)], [...cells, cell(unregistered)],
    ...cells.map(({ stop }, i) => cells.map((c, j) => i === j ? { ...c, stop: stop ? null : quiet } : c)),
    cells.map(c => c.resource === idle ? cell(idle, stop) : c)
  ];
  for (const controls of cases) reject(f, { ...inventory, controls });
  f.db.moveFencedBatchAt(plan, f.planRoot);
  for (const controls of cases) {
    const changed = { ...plan, controls };
    assert.throws(() => reconcileFencedHandoffAt(path, changed, pin(changed)));
  }
  assert.deepEqual(f.db.checkpoint(), f.after);
});

test("[EXP] the manifest binds every selected message and requires registered movers", t => {
  const f = sample(t), { inventory } = f;
  for (const messages of [
    [], [x], [y], [x, x], [x, y, z], [x, y, event(b, 3)], [x, y, event(idle, 4)],
    [x, y, { ...x, input: hash("alternate") }], [x, y, { ...y, effect: hash("alternate") }],
    ...Object.keys(x).map(k => [{ ...x, [k]: hash("different") }, y])
  ]) reject(f, { ...inventory, messages });
  const [first, last] = inventory.moves;
  const rogue = { ...first, resource: unregistered };
  for (const moves of [
    [rogue, last], [first, { ...first, resource: sibling }, last], [first, { ...last, destination: "region-0" }],
    [first, { ...last, ticket: first.ticket }], [first, { ...last, ticket: { ...last.ticket, generation: 2 } }]
  ]) reject(f, { ...inventory, moves });
});

test("[EXP] a zero-message shard preserves an idle retirement before the first delivery", t => {
  const { db, path } = setup(t, [a, sibling, idle], 1);
  const before = db.retire(idle, quiet).checkpoint;
  const inventory = { moves: [move(db, idle, "region-1")], messages: [],
    controls: [cell(a), cell(idle, quiet), cell(sibling)] };
  const { afterRoot, planRoot } = reviewFencedHandoff(path, inventory, before.root);
  const plan = { ...inventory, beforeRoot: before.root, afterRoot };
  const after = checkpoint(1, [], inventory.controls, inventory.moves);
  assert.equal(afterRoot, after.root);
  assert.equal(planRoot, pin(plan));
  observe({ path, plan, planRoot }, "UNKNOWN", before);
  assert.deepEqual(db.moveFencedBatchAt(plan, planRoot).checkpoint, after);
  observe({ path, plan, planRoot }, "MATCH", after);
  assert.throws(() => db.deliver(db.route(idle), event(idle, 1)));
  assert.equal(db.deliver(db.route(a), x), "RECORDED");
  assert.throws(() => db.deliver(db.route(sibling), y));
  assert.equal(db.checkpoint().count, 1);
});

test("[EXP] saturated queues and full inventories may exceed the delivery batch limit", t => {
  const same = [];
  for (let n = 0; same.length < 65 && n < 6000; n++) if (shard(hash(n)) === shard(a)) same.push(hash(n));
  assert.equal(same.length, 65);
  const { db, path } = setup(t, same, 65);
  const ticket = db.route(a);
  const messages = Array.from({ length: 65 }, (_, i) => event(a, i));
  const rows = messages.map(event => ({ ticket, event }));
  assert.throws(() => db.deliverBatch(rows));
  db.deliverBatch(rows.slice(0, 64));
  const before = db.deliverBatch(rows.slice(64)).checkpoint;
  const inventory = { moves: [move(db, a, "region-4")], messages, controls: same.map(r => cell(r)) };
  const { afterRoot, planRoot } = reviewFencedHandoff(path, inventory, before.root);
  const plan = { ...inventory, beforeRoot: before.root, afterRoot };
  assert.equal(planRoot, pin(plan));
  assert.equal(db.moveFencedBatchAt(plan, planRoot).checkpoint.count, 65);
  observe({ path, plan, planRoot }, "MATCH", checkpoint(65, messages, inventory.controls, inventory.moves));
  assert.throws(() => db.deliver(db.route(a), event(a, 100)));
  assert.equal(db.retire(idle, quiet).checkpoint.count, 65);
});

test("[EXP] a reviewed predecessor is stale after unrelated retirement, partial handoff or owner return", t => {
  for (const change of ["retire", "partial", "return"]) {
    const f = sample(t), { path, plan, before, planRoot } = f;
    const reader = f.open(before.root);
    const [first] = plan.moves;
    if (change === "retire") f.db.retire(outside, quiet);
    else {
      const moved = f.db.move(first.resource, first.ticket, first.destination);
      if (change === "return") f.db.move(first.resource, moved, first.ticket.owner);
    }
    const current = f.db.checkpoint();
    assert.throws(() => reader.moveFencedBatchAt(plan, planRoot));
    assert.throws(() => reviewFencedHandoff(path, f.inventory, before.root));
    assert.throws(() => reconcileFencedHandoffAt(path, plan, planRoot));
    if (change === "return") assert.throws(() => reviewFencedHandoff(path, f.inventory, current.root));
    assert.deepEqual(reader.checkpoint(), current);
  }
});

test("[EXP] both endpoint roots must describe the same transition, even with a matching plan digest", t => {
  const f = sample(t), { db, path, plan, before, after, planRoot } = f;
  const wrongAfter = { ...plan, afterRoot: hash("other successor") };
  const wrongBefore = { ...plan, beforeRoot: hash("other predecessor") };
  const reversed = { ...plan, beforeRoot: after.root, afterRoot: before.root };
  for (const candidate of [wrongAfter, wrongBefore, reversed]) {
    assert.throws(() => db.moveFencedBatchAt(candidate, pin(candidate)));
    assert.throws(() => reconcileFencedHandoffAt(path, candidate, pin(candidate)));
  }
  for (const invalid of [undefined, zero, hash("different"), planRoot.toUpperCase()]) {
    assert.throws(() => db.moveFencedBatchAt(plan, invalid));
    assert.throws(() => reconcileFencedHandoffAt(path, plan, invalid));
  }
  assert.deepEqual(db.checkpoint(), before);
  db.moveFencedBatchAt(plan, planRoot);
  for (const candidate of [wrongAfter, wrongBefore, reversed]) {
    assert.throws(() => reconcileFencedHandoffAt(path, candidate, pin(candidate)));
  }
  assert.deepEqual(db.checkpoint(), after);
});

test("[EXP] a later route failure or control mutation rolls back the entire handoff", t => {
  const f = sample(t), { db, path, plan, planRoot, before } = f;
  const sql = new DatabaseSync(path);
  try {
    for (const fault of [
      "SELECT RAISE(ABORT,'test interruption')",
      "UPDATE fences SET stop='" + zero + "' WHERE resource='" + idle + "'"
    ]) {
      sql.exec("CREATE TRIGGER fault AFTER UPDATE ON routes WHEN NEW.shard=" + shard(b) + " BEGIN " + fault + "; END");
      try { assert.throws(() => db.moveFencedBatchAt(plan, planRoot)); }
      finally { sql.exec("DROP TRIGGER fault"); }
      for (const { resource, ticket } of plan.moves) assert.deepEqual(db.route(resource), ticket);
      assert.deepEqual(db.checkpoint(), before);
      observe(f, "UNKNOWN", before);
    }
  } finally { sql.close(); }
});

test("[EXP] malformed manifests fail without reading getters or touching the checkpoint", t => {
  const f = sample(t), { db, path, inventory, plan, planRoot, before } = f;
  let calls = 0;
  const accessor = { resource: a, get stop() { calls++; return stop; } };
  const list = Object.defineProperty([], "0", { enumerable: true, get() { calls++; return x; } });
  for (const patch of [
    { moves: [] }, { moves: Array(65).fill(plan.moves[0]) }, { messages: list }, { messages: new Array(1) },
    { messages: [{ ...x, extra: true }, y] }, { controls: [] }, { controls: null }, { unexpected: true },
    { controls: [accessor, ...inventory.controls.slice(1)] },
    ...[undefined, zero, stop.toUpperCase(), "absent", false].map(value =>
      ({ controls: [{ resource: a, stop: value }, ...inventory.controls.slice(1)] }))
  ]) {
    const malformed = { ...plan, ...patch };
    assert.throws(() => fencedHandoffRoot(malformed));
    assert.throws(() => reviewFencedHandoff(path, { ...inventory, ...patch }, before.root));
    assert.throws(() => db.moveFencedBatchAt(malformed, planRoot));
    assert.throws(() => reconcileFencedHandoffAt(path, malformed, planRoot));
  }
  assert.equal(calls, 0);
  assert.deepEqual(db.checkpoint(), before);
});

test("[EXP] plain and missing inboxes cannot stand in for the reviewed fenced state", t => {
  const { db, path } = setup(t, null);
  db.deliver(db.route(a), x);
  const before = db.checkpoint();
  const inventory = { moves: [move(db, a, "region-1")], messages: [x], controls: [cell(a)] };
  const plan = { ...inventory, beforeRoot: before.root, afterRoot: hash("successor") };
  const missing = path + ".missing";
  assert.equal(db.moveFencedBatchAt, undefined);
  for (const file of [path, missing]) {
    assert.throws(() => reviewFencedHandoff(file, inventory, before.root));
    assert.throws(() => reconcileFencedHandoffAt(file, plan, pin(plan)));
  }
  assert.equal(existsSync(missing), false);
  assert.deepEqual(db.checkpoint(), before);
});
