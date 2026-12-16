// [EXP] One order, two parcels. Synthetic digests and local storage only.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { Worker } from "node:worker_threads";
import { domainHash } from "../src/canonical.mjs";
import { pinHereOrder } from "../src/here-order.mjs";
import { createFencedInbox, openInbox } from "../src/resource-inbox.mjs";

const id = key => domainHash("lifepp:scale-lab:here-order:test:v1", key);
const manifest = Object.fromEntries([
  "order", "first", "second", "recipient", "point", "merchant", "dock", "route", "lock"
].map(key => [key, id(key)]));
const order = pinHereOrder(manifest);
const receipt = (key, parcel = manifest.first) => ({
  parcel, party: manifest.recipient, place: manifest.point,
  root: id("root-" + key), input: id("input-" + key), evidence: id("evidence-" + key)
});

function fixture(t) {
  const dir = mkdtempSync(join(tmpdir(), "here-order-"));
  const path = join(dir, "inbox.sqlite");
  let db = createFencedInbox(path, 12, [order.resource]);
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  const args = () => [db, db.route(order.resource), db.checkpoint().root];
  function start() {
    order.survey(...args());
    order.load(...args());
  }
  function reopen() {
    const pin = db.checkpoint().root;
    db.close();
    db = openInbox(path, pin);
    return db;
  }
  return { db, path, args, start, reopen };
}

test("[EXP] four connections contest a single parcel at the same checkpoint", { timeout: 30000 }, async t => {
  const { path, db, args, start } = fixture(t);
  start();
  const [, ticket, root] = args();
  const channels = ["D01", "H01", "R01", "D01"];
  const signal = new Int32Array(new SharedArrayBuffer(4));
  const workers = [];
  let ready = 0;
  try {
    const outcomes = await Promise.all(channels.map((channel, i) => new Promise((resolve, reject) => {
      const worker = new Worker(new URL("./fixtures/here-contender.mjs", import.meta.url), {
        workerData: { path, manifest, channel, request: receipt(i), ticket, root, signal },
        env: {}, execArgv: []
      });
      workers.push(worker);
      let result;
      worker.on("message", item => {
        if (item !== "ready") result = item;
        else if (++ready === channels.length) {
          Atomics.store(signal, 0, 1);
          Atomics.notify(signal, 0);
        }
      });
      worker.on("error", reject);
      worker.on("exit", code => code === 0 && result ? resolve(result) : reject(Error("WORKER_FAILED")));
    })));
    assert.equal(outcomes.filter(x => x === "CHECKPOINT_MISMATCH").length, 3);
    const winner = outcomes.findIndex(x => x.recorded === 1);
    assert.notEqual(winner, -1);
    assert.deepEqual(outcomes[winner].checkpoint, db.checkpoint());
    assert.equal(db.checkpoint().count, 3);
    for (const [i, channel] of channels.entries()) {
      if (i === winner) assert.equal(order.record(...args(), channel, receipt(i)).replayed, 1);
      else assert.throws(() => order.record(...args(), channel, receipt(i)), /BATCH_CONFLICT/);
    }
    assert.deepEqual(db.checkpoint(), outcomes[winner].checkpoint);
  } finally {
    await Promise.allSettled(workers.map(worker => worker.terminate()));
  }
});

test("[EXP] S01 and D02 pin the reviewed route and locked two-parcel manifest", t => {
  const { db, args } = fixture(t);
  const x = receipt(1);
  assert.throws(() => order.load(...args()), /MISSING_PREDECESSOR/);
  assert.throws(() => order.record(...args(), "D01", x), /MISSING_PREDECESSOR/);
  assert.equal(order.survey(...args()).recorded, 1);
  assert.throws(() => order.record(...args(), "D01", x), /MISSING_PREDECESSOR/);
  assert.equal(order.load(...args()).recorded, 1);
  assert.equal(order.load(...args()).replayed, 1);
  const initial = db.checkpoint();
  for (const change of ["route", "lock", "first", "recipient", "point"]) {
    const drift = pinHereOrder({ ...manifest, [change]: id("replacement") });
    assert.equal(drift.resource, order.resource);
    assert.throws(() => drift.survey(...args()), /BATCH_CONFLICT/);
    assert.throws(() => drift.load(...args()), /MISSING_PREDECESSOR/);
  }
  for (const patch of [{ party: id("agent") }, { place: id("downstairs") }]) {
    assert.throws(() => order.record(...args(), "H01", { ...x, ...patch }), /WRONG_ENDPOINT/);
  }
  assert.throws(() => order.record(...args(), "D01", receipt(2, id("other"))), /WRONG_PARCEL/);
  assert.deepEqual(db.checkpoint(), initial);
});

test("[EXP] D01, assisted H01 and R01 compete for one slot across new inputs and roots", t => {
  const { args, start, reopen } = fixture(t);
  start();
  const first = receipt(1), second = receipt(2, manifest.second);
  const stale = args();
  const result = order.record(...args(), "H01", first);
  assert.equal(result.recorded, 1);
  for (const key of ["executionAuthorized", "productionAuthorized", "retryAuthorized"]) {
    assert.equal(result[key], false);
  }
  assert.throws(() => order.record(...stale, "D01", receipt(3)), /CHECKPOINT_MISMATCH/);
  const db = reopen();
  assert.equal(order.record(...args(), "H01", first).replayed, 1);
  for (const channel of ["D01", "H01", "R01"]) {
    assert.throws(() => order.record(...args(), channel, receipt(channel)), /BATCH_CONFLICT/);
  }
  assert.throws(() => order.record(...args(), "D01", { ...second, input: first.input }), /BATCH_CONFLICT/);
  assert.equal(order.record(...args(), "D01", second).recorded, 1);
  assert.equal(db.checkpoint().count, 4);
});

test("[EXP] R01 requires the exact refusal before an independent merchant receipt", t => {
  const { db, args, start } = fixture(t);
  start();
  const refused = receipt(1);
  const back = { ...receipt(2), party: manifest.merchant, place: manifest.dock };
  assert.throws(() => order.returned(...args(), refused, back), /MISSING_PREDECESSOR/);
  order.record(...args(), "R01", refused);
  assert.throws(() => order.record(...args(), "H01", receipt(3)), /BATCH_CONFLICT/);
  assert.throws(() => order.returned(...args(), receipt(4), back), /MISSING_PREDECESSOR/);
  assert.throws(() => order.returned(...args(), refused, receipt(4)), /WRONG_ENDPOINT/);
  assert.throws(() => order.returned(...args(), refused, { ...back, parcel: manifest.second }), /WRONG_PARCEL/);
  assert.equal(order.returned(...args(), refused, back).recorded, 1);
  assert.equal(order.returned(...args(), refused, back).replayed, 1);
  assert.throws(() => order.returned(...args(), refused, { ...back, input: id("new") }), /BATCH_CONFLICT/);
  assert.equal(db.checkpoint().count, 4);
});

test("[EXP] UNKNOWN remains occupied and a stop blocks the unused sibling after reopen", t => {
  const { db, args, start, reopen } = fixture(t);
  start();
  order.record(...args(), "UNKNOWN", receipt(1));
  for (const channel of ["H01", "D01", "R01"]) {
    assert.throws(() => order.record(...args(), channel, receipt(channel)), /BATCH_CONFLICT/);
  }
  const stale = args();
  const next = receipt(2, manifest.second);
  const stop = db.retire(order.resource, id("retirement"));
  assert.throws(() => order.record(...stale, "D01", next), /CHECKPOINT_MISMATCH/);
  const restored = reopen();
  for (const channel of ["D01", "H01", "R01"]) {
    assert.throws(() => order.record(...args(), channel, next), /RESOURCE_RETIRED/);
  }
  assert.deepEqual(restored.checkpoint(), stop.checkpoint);
  assert.equal(restored.checkpoint().count, 3);
});

test("[EXP] reject ambiguous, redirected or executable data before recording", t => {
  const { db, args, start } = fixture(t);
  start();
  const initial = db.checkpoint();
  assert.throws(() => pinHereOrder({ ...manifest, first: manifest.second }), /AMBIGUOUS_MANIFEST/);
  assert.throws(() => pinHereOrder({ ...manifest, lock: null }), /INVALID_REVIEW/);
  const x = receipt(1);
  for (const value of [{ ...x, effect: id("redirect") }, { ...x, [Symbol()]: 1 },
    { ...x, get party() { throw Error("getter called"); } }, new Proxy(x, {})]) {
    assert.throws(() => order.record(...args(), "D01", value), /INVALID_REVIEW/);
  }
  assert.throws(() => order.record(...args(), "OTHER", x), /INVALID_CHANNEL/);
  assert.deepEqual(db.checkpoint(), initial);
});
