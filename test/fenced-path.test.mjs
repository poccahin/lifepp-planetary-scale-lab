// [EXP] Local state correspondence only. Hash the path independently of the reader.
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createFencedInbox, createInbox, fencedHandoffRoot, fencedPathRoot,
  reconcileFencedHandoffAt, reconcileFencedPathAt, reconcileRetirementAt,
  reviewFencedHandoff } from "../src/resource-inbox.mjs";

const hash = n => domainHash("lifepp:scale-lab:fenced-path-test:v1", n);
const zero = "sha256:" + "0".repeat(64);
const pin = steps => domainHash("lifepp:scale-lab:resource-inbox:v1:fenced-path",
  steps.map(s => s.kind === "HANDOFF" ? { kind: s.kind, planRoot: s.planRoot } : s));
const event = (resource, n) => ({
  resource, input: hash([n, 1]), effect: hash([n, 2]), evidence: hash([n, 3])
});
const [a, sibling, idle, b, outside] = [0, 40, 145, 1, 2].map(hash);
const x = event(a, 1), y = event(sibling, 2), quiet = hash("idle"), stop = hash("stop");
const handoff = plan => ({ kind: "HANDOFF", plan, planRoot: fencedHandoffRoot(plan) });

function setup(t, roster) {
  const dir = mkdtempSync(join(tmpdir(), "fenced-path-"));
  const path = join(dir, "inbox.sqlite");
  const db = roster ? createFencedInbox(path, 4, roster) : createInbox(path, 4);
  t.after(() => { db.close(); rmSync(dir, { recursive: true, force: true }); });
  return { db, path };
}

function retire(db, resource, stop) {
  const beforeRoot = db.checkpoint().root;
  const afterRoot = db.retire(resource, stop).checkpoint.root;
  return { kind: "RETIRE", resource, stop, beforeRoot, afterRoot };
}

function sample(t) {
  const { db, path } = setup(t, [a, sibling, idle, b, outside]);
  assert.deepEqual([a, sibling, idle, b, outside].map(r => db.route(r).shard), [51, 51, 51, 62, 34]);
  db.deliverBatch([x, y].map(event => ({ event, ticket: db.route(event.resource) })));
  function move(destination, other, idleStop = null) {
    const moves = [{ resource: a, ticket: db.route(a), destination }];
    const controls = [a, sibling, idle].map(resource => ({ resource, stop: resource === idle ? idleStop : null }));
    if (other) {
      moves.push({ resource: b, ticket: db.route(b), destination: other });
      controls.push({ resource: b, stop: null });
    }
    const inventory = { moves, messages: [x, y], controls };
    const beforeRoot = db.checkpoint().root;
    const { afterRoot, planRoot } = reviewFencedHandoff(path, inventory, beforeRoot);
    const plan = { ...inventory, beforeRoot, afterRoot };
    db.moveFencedBatchAt(plan, planRoot);
    return { kind: "HANDOFF", plan, planRoot };
  }
  const steps = [move("region-1", "region-4"), move("region-0"), retire(db, idle, quiet),
    move("region-3", "region-0", quiet), retire(db, a, stop)];
  return { db, path, steps, checkpoint: db.checkpoint() };
}

function match(path, steps, checkpoint, handoffs, retirements) {
  const pathRoot = pin(steps);
  assert.equal(fencedPathRoot(steps), pathRoot);
  const result = reconcileFencedPathAt(path, steps, pathRoot, checkpoint.root);
  assert.deepEqual(result, { claim_label: "[EXP]", observation: "MATCH", checkpoint, pathRoot,
    handoffs, retirements, executionAuthorized: false, retryAuthorized: false, productionAuthorized: false });
  assert.ok(Object.isFrozen(result) && Object.isFrozen(result.checkpoint));
}

test("[EXP] successive handoffs, owner returns and interleaved stops reconcile without writes", t => {
  const { db, path, steps, checkpoint } = sample(t);
  const original = structuredClone(steps);
  const reader = new DatabaseSync(path, { readOnly: true });
  try {
    const version = () => reader.prepare("PRAGMA data_version").get().data_version;
    const initial = version();
    match(path, steps, checkpoint, 3, 2);
    match(path, steps, checkpoint, 3, 2);
    assert.deepEqual(steps, original);
    const equivalent = structuredClone(steps);
    equivalent[0].plan.messages.reverse();
    equivalent[0].plan.controls.reverse();
    assert.equal(fencedPathRoot(equivalent), pin(steps));
    match(path, equivalent, checkpoint, 3, 2);
    assert.equal(version(), initial);
  } finally { reader.close(); }
  assert.equal(db.route(a).generation, 4);
  assert.equal(db.route(b).generation, 3);
  assert.equal(db.deliver(db.route(a), x), "REPLAY");
  assert.equal(db.retire(idle, quiet).status, "REPLAY");
  assert.throws(() => db.deliver(db.route(idle), event(idle, 3)), /RESOURCE_RETIRED/);
  assert.deepEqual(db.checkpoint(), checkpoint);
});

test("[EXP] every historical inventory and intermediate root must hold even with fresh digests", t => {
  const { db, path, steps, checkpoint } = sample(t);
  const [first, back, retired, last, final] = steps;
  const { moves, controls } = first.plan;
  const changed = patch => handoff({ ...first.plan, ...patch });
  const reject = (candidate, reason) => assert.throws(() =>
    reconcileFencedPathAt(path, candidate, pin(candidate), checkpoint.root), reason);
  const rejectFirst = (patch, reason) => reject([changed(patch), ...steps.slice(1)], reason);
  for (const messages of [[x], [x, { ...y, evidence: hash("changed") }], [x, y, event(idle, 3)]]) {
    rejectFirst({ messages }, /MANIFEST_MISMATCH/);
  }
  rejectFirst({ controls: controls.filter(c => c.resource !== idle) }, /CONTROL_MISMATCH/);
  rejectFirst({ controls: controls.map(c => c.resource === idle ? { ...c, stop: quiet } : c) }, /CONTROL_MISMATCH/);
  const wrongTicket = { ...moves[0].ticket, generation: 3 };
  rejectFirst({ moves: [{ ...moves[0], ticket: wrongTicket }, moves[1]] }, /STALE_WRITER/);
  rejectFirst({ moves: [{ ...moves[0], destination: "region-5" }, moves[1]] }, /STALE_WRITER/);
  rejectFirst({ beforeRoot: hash("other predecessor") }, /CHECKPOINT_MISMATCH/);
  const fake = hash("invented intermediate");
  reject([changed({ afterRoot: fake }), handoff({ ...back.plan, beforeRoot: fake }), retired, last, final],
    /CHECKPOINT_MISMATCH/);
  reject([first, back, { ...retired, stop }, last, final], /STOP_MISMATCH/);
  reject([first, back, { ...retired, resource: outside }, last, final], /STOP_MISMATCH/);
  reject([first, back, retired, last, { ...final, stop: quiet }], /STOP_MISMATCH/);
  const reordered = [changed({ moves: moves.toReversed() }), ...steps.slice(1)];
  assert.notEqual(fencedPathRoot(reordered), pin(steps));
  for (const candidate of [reordered, steps.slice(1)]) {
    assert.throws(() => reconcileFencedPathAt(path, candidate, pin(steps), checkpoint.root), /PATH_ROOT_MISMATCH/);
  }
  for (const candidate of [steps.toReversed(), [first, back, last, final]]) {
    reject(candidate, /DISCONNECTED_PATH/);
  }
  assert.deepEqual(db.checkpoint(), checkpoint);
});

test("[EXP] the retained terminal pin excludes predecessors, restored prefixes and unrelated writes", t => {
  const { db, path, steps, checkpoint } = sample(t);
  const restored = setup(t, [a, sibling, idle, b, outside]);
  restored.db.deliverBatch([x, y].map(event => ({ event, ticket: restored.db.route(event.resource) })));
  const [first] = steps;
  const final = steps.at(-1);
  assert.equal(reconcileFencedHandoffAt(restored.path, first.plan, first.planRoot).observation, "UNKNOWN");
  for (const step of steps.slice(0, -1)) {
    assert.throws(() => reconcileFencedPathAt(restored.path, steps, pin(steps), checkpoint.root), /CHECKPOINT_MISMATCH/);
    if (step.kind === "HANDOFF") restored.db.moveFencedBatchAt(step.plan, step.planRoot);
    else restored.db.retire(step.resource, step.stop);
  }
  const prior = restored.db.checkpoint();
  assert.equal(prior.root, final.beforeRoot);
  assert.equal(reconcileRetirementAt(restored.path, a, stop, prior.root).observation, "UNKNOWN");
  assert.throws(() => reconcileFencedPathAt(restored.path, steps, pin(steps), checkpoint.root), /CHECKPOINT_MISMATCH/);
  const prefix = steps.slice(0, -1);
  match(restored.path, prefix, prior, 3, 1);
  assert.throws(() => reconcileFencedPathAt(restored.path, prefix, pin(prefix), checkpoint.root), /CHECKPOINT_MISMATCH/);
  for (const bad of [undefined, zero, prior.root, hash("wrong")]) {
    assert.throws(() => reconcileFencedPathAt(path, steps, pin(steps), bad));
    assert.throws(() => reconcileFencedPathAt(path, steps, bad, checkpoint.root));
  }
  db.deliver(db.route(outside), event(outside, 4));
  const latest = db.checkpoint();
  assert.throws(() => reconcileFencedPathAt(path, steps, pin(steps), checkpoint.root), /CHECKPOINT_MISMATCH/);
  const extended = [...prefix, { ...final, afterRoot: latest.root }];
  assert.throws(() => reconcileFencedPathAt(path, extended, pin(extended), latest.root), /CHECKPOINT_MISMATCH/);
  assert.deepEqual(db.checkpoint(), latest);
});

test("[EXP] one through 64 steps are supported with strict data shapes and no cycles", t => {
  const roster = Array.from({ length: 65 }, (_, i) => hash(i));
  const { db, path } = setup(t, roster);
  const steps = roster.slice(0, 64).map(r => retire(db, r, hash(["stop", r])));
  const checkpoint = db.checkpoint();
  match(path, steps.slice(-1), checkpoint, 0, 1);
  match(path, steps, checkpoint, 0, 64);
  const [one, two] = steps;
  assert.throws(() => fencedPathRoot([one, { ...two, afterRoot: one.beforeRoot }]), /REPEATED_CHECKPOINT/);
  assert.throws(() => fencedPathRoot([{ ...one, beforeRoot: one.afterRoot }]), /REPEATED_CHECKPOINT/);
  let calls = 0;
  const accessor = { ...one, get stop() { calls++; return one.stop; } };
  const tag = { ...one, get kind() { calls++; return one.kind; } };
  const list = Object.defineProperty([], "0", { enumerable: true, get() { calls++; return one; } });
  for (const bad of [
    [], new Array(1), list, [accessor], [tag], [{ ...one, extra: true }], [{ ...one, kind: "MOVE" }],
    ...["resource", "stop", "beforeRoot", "afterRoot"].map(key => [{ ...one, [key]: zero }])
  ]) {
    assert.throws(() => fencedPathRoot(bad));
    assert.throws(() => reconcileFencedPathAt(path, bad, pin(steps), checkpoint.root));
  }
  assert.equal(calls, 0);
  assert.deepEqual(db.checkpoint(), checkpoint);
  const tooLong = [...steps, retire(db, roster.at(-1), stop)];
  assert.throws(() => fencedPathRoot(tooLong), /INVALID_BATCH/);
  assert.throws(() => reconcileFencedPathAt(path, tooLong, pin(tooLong), tooLong.at(-1).afterRoot), /INVALID_BATCH/);
});

test("[EXP] invalid handoff digests, missing files and legacy inboxes fail closed", t => {
  const { steps, checkpoint } = sample(t);
  const { path, db } = setup(t);
  const before = db.checkpoint();
  const [first] = steps;
  assert.throws(() => fencedPathRoot([{ ...first, planRoot: hash("other plan") }]), /PLAN_ROOT_MISMATCH/);
  const missing = path + ".missing";
  assert.throws(() => reconcileFencedPathAt(path, steps, pin(steps), checkpoint.root), /FENCED_INBOX_REQUIRED/);
  assert.throws(() => reconcileFencedPathAt(missing, steps, pin(steps), checkpoint.root));
  assert.equal(existsSync(missing), false);
  assert.deepEqual(db.checkpoint(), before);
});
