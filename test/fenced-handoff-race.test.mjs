// [EXP] Local processes and opaque digests only. No authority or effects.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import {
  createFencedInbox, openInbox, reconcileFencedHandoffAt, reconcileRetirementAt, reviewFencedHandoff
} from "../src/resource-inbox.mjs";

const domain = "lifepp:scale-lab:resource-inbox:v1";
const hash = value => domainHash("lifepp:scale-lab:fenced-handoff-race:v1", value);
const shard = resource => Number.parseInt(domainHash(domain + ":shard", resource).slice(7, 15), 16) % 64;
const ticket = resource => ({ claim_label: "[EXP]", shard: shard(resource), owner: "region-0", generation: 1 });
const [closed, idle, other, shared] = [0, 1, 2, 88].map(n => hash(["resource", n]));
const event = (resource, n) => ({
  resource, input: hash(["input", n]), effect: hash(["effect", n]), evidence: hash(["evidence", n])
});
const prior = event(closed, 0), untouched = event(other, 1), incoming = event(shared, 2);
const marker = hash("prior-stop"), stop = hash("new-stop");
const moves = [idle, closed].map((resource, i) => ({
  resource, ticket: ticket(resource), destination: "region-" + (i + 1)
}));
const successors = moves.map(m => ({ ...m.ticket, owner: m.destination, generation: 2 }));
const controls = [{ resource: shared, stop: null }, { resource: closed, stop: marker }, { resource: idle, stop: null }];
const inventory = { moves, messages: [prior], controls };
const compare = (a, b) => a.resource < b.resource ? -1 : a.resource > b.resource ? 1 : 0;

// Compute the possible complete file roots before any process gets a handle.
function expected(moved, retired = false, delivered = false) {
  const routes = Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 }));
  if (moved) for (const { shard, owner, generation } of successors) routes[shard] = { shard, owner, generation };
  const messages = (delivered ? [prior, untouched, incoming] : [prior, untouched]).sort(compare);
  const fences = [...controls, { resource: other, stop: null }].map(cell => ({
    resource: cell.resource, stop: retired && cell.resource === shared ? stop : cell.stop ?? "sha256:" + "0".repeat(64)
  })).sort(compare);
  const root = domainHash(domain + ":fenced-checkpoint", { limit: 4, routes, messages, fences });
  return { claim_label: "[EXP]", root, count: messages.length };
}
const before = expected(false), after = expected(true);
const plan = { ...inventory, beforeRoot: before.root, afterRoot: after.root };
const planRoot = domainHash(domain + ":fenced-handoff", { ...plan, controls: [...controls].sort(compare) });
const reconcile = path => reconcileFencedHandoffAt(path, plan, planRoot);

function checkFlags(value) {
  assert.equal(value.claim_label, "[EXP]");
  for (const key of ["executionAuthorized", "productionAuthorized", "retryAuthorized"]) assert.equal(value[key], false);
}

function setup(t) {
  assert.equal(shard(closed), shard(shared));
  assert.equal(new Set([closed, idle, other].map(shard)).size, 3);
  const dir = mkdtempSync(join(tmpdir(), "fenced-handoff-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, "inbox.sqlite");
  const db = createFencedInbox(path, 4, [shared, other, idle, closed]);
  try {
    for (const row of [prior, untouched]) assert.equal(db.deliver(ticket(row.resource), row), "RECORDED");
    assert.deepEqual(db.retire(closed, marker).checkpoint, before);
  } finally { db.close(); }
  const review = reviewFencedHandoff(path, inventory, before.root);
  checkFlags(review);
  assert.equal(review.beforeRoot, before.root);
  assert.equal(review.afterRoot, after.root);
  assert.equal(review.planRoot, planRoot);
  return path;
}

function attempt(db, operation) {
  if (operation === "retire") return db.retire(shared, stop);
  try {
    if (operation === "deliver") return { claim_label: "[EXP]", status: db.deliver(ticket(shared), incoming) };
    return db.moveFencedBatchAt(plan, planRoot);
  } catch (error) {
    assert.equal(error.message, operation === "deliver" ? "STALE_WRITER" : "CHECKPOINT_MISMATCH");
    return { claim_label: "[EXP]", status: error.message };
  }
}

const silent = op => op === "before" || op === "after";
function worker(path, operation) {
  const db = openInbox(path, before.root);
  assert.deepEqual(db.route(shared), ticket(shared));
  process.once("message", signal => {
    assert.equal(signal, "go");
    if (operation === "before") process.exit(73);
    const result = attempt(db, operation);
    if (operation === "after") {
      assert.equal(result.status, "MOVED");
      process.exit(73); // Committed, before the IPC reply or db.close().
    }
    db.close();
    process.send(result);
  });
  process.send("ready");
}

async function race(path, ...operations) {
  const peers = [];
  try {
    for (const operation of operations) {
      const child = fork(new URL(import.meta.url), ["--handoff-peer", path, operation], {
        env: {}, execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"], timeout: 20000, killSignal: "SIGKILL"
      });
      const ready = Promise.withResolvers(), exit = Promise.withResolvers(), messages = [];
      peers.push({ child, operation, messages, ready: ready.promise, done: exit.promise });
      child.once("error", () => ready.resolve(false));
      child.on("message", value => {
        messages.push(value);
        if (value === "ready") ready.resolve(true);
      });
      child.once("close", code => { ready.resolve(false); exit.resolve(code); });
    }
    // No writer starts until all have verified the same original checkpoint.
    assert.ok((await Promise.all(peers.map(p => p.ready))).every(Boolean));
    for (const p of peers) p.child.send("go");
    return await Promise.all(peers.map(async ({ operation, messages, done }) => {
      assert.equal(await done, silent(operation) ? 73 : 0);
      assert.equal(messages.shift(), "ready");
      assert.equal(messages.length, silent(operation) ? 0 : 1);
      return messages[0];
    }));
  } finally {
    for (const { child } of peers) if (child.exitCode === null && child.signalCode === null) child.kill();
    await Promise.all(peers.map(p => p.done));
  }
}

function checkFile(path, moved, retired = false, delivered = false) {
  const pin = expected(moved, retired, delivered);
  if (retired || delivered) assert.throws(() => reconcile(path), /CHECKPOINT_MISMATCH/);
  else {
    const result = reconcile(path);
    checkFlags(result);
    assert.equal(result.planRoot, planRoot);
    assert.equal(result.observation, moved ? "MATCH" : "UNKNOWN");
    assert.deepEqual(result.checkpoint, pin);
  }
  const db = openInbox(path, pin.root);
  try {
    moves.forEach((m, i) => assert.deepEqual(db.route(m.resource), moved ? successors[i] : m.ticket));
    if (moved) assert.throws(() => db.deliver(ticket(shared), incoming), /STALE_WRITER/);
    if (retired) assert.throws(() => db.deliver(db.route(shared), incoming), /RESOURCE_RETIRED/);
    assert.throws(() => db.deliver(db.route(closed), event(closed, 3)), /RESOURCE_RETIRED/);
    const items = [prior, untouched, incoming].map(event => ({ event, ticket: db.route(event.resource) }));
    assert.deepEqual(db.observeBatch(items, pin.root).observations, ["MATCH", "MATCH", delivered ? "MATCH" : "ABSENT"]);
    assert.deepEqual(db.checkpoint(), pin);
  } finally { db.close(); }
}

if (process.argv[2] === "--handoff-peer") {
  worker(...process.argv.slice(3));
} else {
  for (const rival of ["move", "deliver", "retire"]) {
    test("[EXP] preopened fenced handoff competes with " + rival, async t => {
      const path = setup(t);
      const [first, second] = await race(path, "move", rival);
      const winner = [first, second].find(result => result.status === "MOVED");
      const moved = Boolean(winner);
      if (moved) {
        checkFlags(winner);
        assert.equal(winner.planRoot, planRoot);
        assert.deepEqual(winner.tickets, successors);
        assert.deepEqual(winner.checkpoint, after);
      }
      if (first.status !== "MOVED") assert.equal(first.status, "CHECKPOINT_MISMATCH");
      if (rival === "move") {
        assert.deepEqual([first.status, second.status].sort(), ["CHECKPOINT_MISMATCH", "MOVED"]);
      } else if (rival === "deliver") {
        assert.equal(second.status, moved ? "STALE_WRITER" : "RECORDED");
      } else {
        checkFlags(second);
        assert.equal(second.status, "RETIRED");
        assert.deepEqual(second.checkpoint, expected(moved, true));
        assert.equal(reconcileRetirementAt(path, shared, stop, moved ? after.root : before.root).observation, "MATCH");
      }
      checkFile(path, moved, rival === "retire", rival === "deliver" && !moved);
    });
  }

  test("[EXP] retirement succeeds on either side of a transfer, even from an old connection", t => {
    for (const moveFirst of [false, true]) {
      const path = setup(t);
      const mover = openInbox(path, before.root), retiring = openInbox(path, before.root);
      try {
        if (moveFirst) assert.equal(mover.moveFencedBatchAt(plan, planRoot).status, "MOVED");
        assert.equal(retiring.retire(shared, stop).status, "RETIRED");
        if (!moveFirst) assert.throws(() => mover.moveFencedBatchAt(plan, planRoot), /CHECKPOINT_MISMATCH/);
        assert.throws(() => mover.deliver(mover.route(shared), incoming), /RESOURCE_RETIRED/);
      } finally { mover.close(); retiring.close(); }
      checkFile(path, moveFirst, true);
    }
  });

  test("[EXP] identical silent exits leave UNKNOWN or MATCH under the original retained plan", async t => {
    for (const phase of ["before", "after"]) {
      const path = setup(t);
      assert.deepEqual(await race(path, phase), [undefined]);
      // The first cold operation is read-only. Never redispatch a missing reply.
      checkFile(path, phase === "after");
    }
  });
}
