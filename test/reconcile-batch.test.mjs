// [EXP] Local state reconciliation using opaque digests and separately computed pins.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox, reconcileInboxAt, reconciliationRoot } from "../src/resource-inbox.mjs";

const hash = v => domainHash("lifepp:scale-lab:reconcile-test:v1", v);
const a = hash(0), b = hash(1), c = hash(2);
const shards = new Map([[a, 41], [b, 15], [c, 37]]);
const event = (n, resource = a) => ({
  resource, input: hash(["input", n]), effect: hash(["effect", n]), evidence: hash(["body", n])
});
const row = (event, generation = 1) => ({
  event, ticket: { claim_label: "[EXP]", shard: shards.get(event.resource), owner: "region-0", generation }
});
const plan = (event, prior = "ABSENT", generation = 1) => ({ ...row(event, generation), prior });
const key = e => Buffer.from(e.resource + e.input);
function pin(rows, limit = 8, generation = 1) {
  const routes = Array.from({ length: 64 }, (_, shard) => ({
    shard, owner: "region-0", generation: shard === shards.get(a) ? generation : 1
  }));
  const messages = [...rows].sort((x, y) => key(x).compare(key(y)));
  const root = domainHash("lifepp:scale-lab:resource-inbox:v1:checkpoint", { limit, routes, messages });
  return { claim_label: "[EXP]", count: rows.length, root };
}

function setup(t, limit = 8) {
  const dir = mkdtempSync(join(tmpdir(), "reconcile-batch-"));
  const path = join(dir, "inbox.sqlite");
  const db = createInbox(path, limit);
  const handles = [db];
  function close() { while (handles.length) handles.pop().close(); }
  t.after(() => { close(); rmSync(dir, { recursive: true, force: true }); });
  function open(checkpoint) {
    const reader = openInbox(path, checkpoint.root);
    handles.push(reader);
    return reader;
  }
  return { db, open, close, path };
}

function expectResult(result, observation, checkpoint) {
  assert.ok(Object.isFrozen(result) && Object.isFrozen(result.checkpoint));
  assert.deepEqual(result, {
    claim_label: "[EXP]", observation, checkpoint,
    executionAuthorized: false, retryAuthorized: false, productionAuthorized: false
  });
}

function check(db, items, before, after, observation) {
  const current = db.checkpoint();
  const call = () => db.reconcileBatchAt(items, before.root, after.root,
    reconciliationRoot(items, before.root, after.root));
  if (observation) expectResult(call(), observation, observation === "MATCH" ? after : before);
  else assert.throws(call);
  assert.deepEqual(db.checkpoint(), current);
}

if (process.argv[2] === "--lost-reply") {
  const writer = openInbox(process.argv[3], pin([]).root);
  writer.deliverBatchAt([row(event(0))], pin([]).root);
  process.exit(77); // No close or reply.
}

test("[EXP] one-shot recovery opens only an existing inbox before and after writer exit", t => {
  const { path, close } = setup(t);
  close();
  const before = pin([]), after = pin([event(0)]);
  const retained = reconciliationRoot([plan(event(0))], before.root, after.root);
  const read = file => reconcileInboxAt(file, [plan(event(0))], before.root, after.root, retained);
  const missing = path + ".missing";
  assert.throws(() => read(missing));
  assert.equal(existsSync(missing), false);
  expectResult(read(path), "UNKNOWN", before);
  const child = spawnSync(process.execPath, [fileURLToPath(import.meta.url), "--lost-reply", path],
    { timeout: 20000, encoding: "utf8" });
  assert.ifError(child.error);
  assert.equal(child.status, 77, child.stderr);
  assert.equal(child.stdout, "");
  assert.throws(() => reconcileInboxAt(path, [plan(event(0))], pin([event(1)]).root, after.root, retained));
  expectResult(read(path), "MATCH", after);
});

test("[EXP] an omitted replay has the same endpoint roots but a different plan", t => {
  const { db, path } = setup(t);
  const x = event(0), y = event(1);
  const before = pin([x]).root, after = pin([x, y]).root;
  const items = [plan(x, "MATCH"), plan(y)];
  const retained = reconciliationRoot(items, before, after);
  db.deliverBatchAt([row(x)], pin([]).root);
  for (const outcome of ["UNKNOWN", "MATCH"]) {
    assert.equal(reconcileInboxAt(path, items, before, after, retained).observation, outcome);
    for (const substitute of [items.slice(1), [...items].reverse()]) {
      const other = reconciliationRoot(substitute, before, after);
      assert.notEqual(other, retained);
      assert.equal(db.reconcileBatchAt(substitute, before, after, other).observation, outcome);
      assert.throws(() => db.reconcileBatchAt(substitute, before, after, retained), /PLAN_ROOT_MISMATCH/);
    }
    assert.throws(() => db.reconcileBatchAt(items, before, after), /INVALID_DIGEST/);
    if (outcome === "UNKNOWN") db.deliverBatchAt([row(x), row(y)], before);
  }
});

test("[EXP] a mixed plan is read-only across a missing reply and a cold reopen", t => {
  const { db, open, close, path } = setup(t);
  // Equal input and effect on distinct resources. Keep an unrelated predecessor row.
  const x = event(0), y = event(0, b), z = event(1), other = event(2, c);
  const before = pin([x, other]), after = pin([other, x, y, z]);
  const items = [plan(z), plan(x, "MATCH"), plan(y)];
  db.deliverBatchAt([row(other), row(x)], pin([]).root);
  const peer = open(before);
  const watcher = new DatabaseSync(path, { readOnly: true });
  try {
    const version = () => watcher.prepare("PRAGMA data_version").get().data_version;
    const first = version();
    check(peer, items, before, after, "UNKNOWN");
    assert.equal(version(), first);
    db.deliverBatchAt([row(x), row(y), row(z)], before.root); // Discard the reply.
    const second = version();
    assert.notEqual(second, first);
    check(peer, [...items].reverse(), before, after, "MATCH");
    assert.equal(version(), second);
  } finally { watcher.close(); }
  close();
  check(open(after), items, before, after, "MATCH");
});

test("[EXP] exact rows must explain both pins in each direction", t => {
  const { db } = setup(t);
  const x = event(0), y = event(1), z = event(2);
  const before = pin([x]), after = pin([x, y]);
  const items = [plan(x, "MATCH"), plan(y)];
  db.deliverBatch([row(x)]);
  check(db, items, before, pin([x, z]));
  for (const applied of [false, true]) {
    if (applied) db.deliverBatchAt([row(y)], before.root);
    check(db, [plan(x), plan(y, "MATCH")], before, after);
    check(db, [plan(x, "MATCH"), plan(y, "MATCH")], before, after);
    check(db, [plan({ ...x, evidence: z.evidence }, "MATCH"), plan(y)], before, after);
    check(db, [plan(x, "MATCH"), plan({ ...y, effect: x.effect })], before, after);
    check(db, items, after, before);
    check(db, items, before, after, applied ? "MATCH" : "UNKNOWN");
  }
  check(db, items, pin([z]), after);
  check(db, [plan(x), plan(y)], before, after);
  check(db, [plan({ ...y, evidence: z.evidence })], before, after);
});

test("[EXP] partial and unrelated later commits invalidate both retained endpoints", t => {
  const { db, open } = setup(t);
  const x = event(0), y = event(1, b), z = event(2, c);
  const before = pin([]), after = pin([x, y]), items = [plan(x), plan(y)];
  const reader = open(before);
  db.deliverBatch([row(x)]);
  check(reader, items, before, after);
  db.deliverBatch([row(y)]);
  // A matching state cannot identify which writer or batch produced it.
  check(reader, items, before, after, "MATCH");
  db.deliverBatch([row(z)]);
  check(reader, items, before, after);
  check(reader, items, before, pin([x, y, z]));
});

test("[EXP] owner ABA invalidates old tickets even with freshly pinned states", t => {
  const { db } = setup(t);
  const x = event(0), old = plan(x), fresh = plan(x, "ABSENT", 3);
  const before = pin([], 8, 3), after = pin([x], 8, 3);
  const moved = db.move(a, old.ticket, "region-1");
  db.move(a, moved, "region-0");
  check(db, [fresh], pin([]), pin([x]));
  check(db, [old], before, after);
  check(db, [fresh], before, after, "UNKNOWN");
  db.deliverBatchAt([row(x, 3)], before.root);
  check(db, [old], before, after);
  check(db, [fresh], before, after, "MATCH");
});

test("[EXP] ambiguous plans, malformed pins and accessors fail without reading getters", t => {
  const { db } = setup(t);
  const x = event(0), y = event(1), item = plan(x);
  const before = pin([]), after = pin([x]);
  let calls = 0;
  const getter = { ...item, get prior() { calls++; return "ABSENT"; } };
  const list = Object.defineProperty([], "0", { enumerable: true, get() { calls++; return item; } });
  for (const items of [null, [], new Array(1), list, [getter], [row(x)], [plan(x, "CONFLICT")],
    [{ ...item, ignored: true }], [plan({ ...x, evidence: "invalid" })], [item, item]]) {
    check(db, items, before, after);
  }
  assert.equal(calls, 0);
  for (const duplicate of [{ ...y, input: x.input }, { ...y, effect: x.effect }]) {
    check(db, [item, plan(duplicate)], before, pin([x, duplicate]));
  }
  for (const bad of [undefined, before, after, "sha256:bad", before.root.toUpperCase()]) {
    assert.throws(() => db.reconcileBatchAt([item], bad, after.root, hash(0)), /INVALID_DIGEST/);
    assert.throws(() => db.reconcileBatchAt([item], before.root, bad, hash(0)), /INVALID_DIGEST/);
  }
  check(db, [item], before, before);
  check(db, [item], before, after, "UNKNOWN");
});

test("[EXP] projected capacity and the 64-item plan bound apply independently", t => {
  const rows = Array.from({ length: 65 }, (_, i) => event(i));
  const items = rows.map(x => plan(x));
  const { db } = setup(t, 65);
  const before = pin([], 65), after = pin(rows.slice(0, 64), 65);
  check(db, items, before, pin(rows, 65));
  check(db, items.slice(0, 64), before, after, "UNKNOWN");
  db.deliverBatchAt(rows.slice(0, 64).map(x => row(x)), before.root);
  check(db, items.slice(0, 64), before, after, "MATCH");
  const small = setup(t, 1).db;
  check(small, items.slice(0, 2), pin([], 1), pin(rows.slice(0, 2), 1));
});
