// [EXP] One synthetic order, one local inbox, two parcels. No external effect.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { canonicalJson, domainHash } from "../src/canonical.mjs";
import { pinHereOrder } from "../src/here-order.mjs";
import {
  createFencedInbox, fencedHandoffRoot, fencedPathRoot, openInbox,
  reconcileFencedHandoffAt, reconcileFencedPathAt, reconcileRetirementAt, reviewFencedHandoff
} from "../src/resource-inbox.mjs";

const id = key => domainHash("lifepp:scale-lab:here-order-handoff:test:v1", key);
const manifest = Object.fromEntries([
  "order", "first", "second", "recipient", "point", "merchant", "dock", "route", "lock"
].map(key => [key, id(key)]));
const order = pinHereOrder(manifest);
const { resource } = order;
const receipt = (parcel, key) => ({
  parcel, party: manifest.recipient, place: manifest.point,
  root: id("root-" + key), input: id("input-" + key), evidence: id("evidence-" + key)
});
const first = receipt(manifest.first, "unresolved");
const sibling = receipt(manifest.second, "unused");
const stop = id("withdrawal");

function closed(result) {
  assert.equal(result.claim_label, "[EXP]");
  for (const key of ["executionAuthorized", "productionAuthorized", "retryAuthorized"]) {
    assert.equal(result[key], false);
  }
  return result;
}

// The parent retains all reviewed inputs. The child closes its writer after
// commit without sending any acknowledgment, checkpoint or new route.
function commitSilently(path, step) {
  const child = spawnSync(process.execPath, [fileURLToPath(import.meta.url), "--commit"], {
    env: {}, encoding: "utf8", input: canonicalJson({ path, step }), timeout: 15_000
  });
  assert.ifError(child.error);
  assert.equal(child.status, 0, child.stderr);
  assert.equal(child.stdout, "");
}

function review(path, ticket, destination, messages, beforeRoot, retired) {
  const inventory = {
    moves: [{ resource, ticket, destination }],
    controls: [{ resource, stop: retired ? stop : null }], messages
  };
  const check = patch => reviewFencedHandoff(path, { ...inventory, ...patch }, beforeRoot);
  assert.throws(() => check({ messages: messages.slice(0, 2) }), /MANIFEST_MISMATCH/);
  assert.throws(() => check({ messages: order.describeDisposition("D01", first).messages }),
    /MANIFEST_MISMATCH/);
  assert.throws(() => check({ controls: [{ resource, stop: retired ? null : stop }] }),
    /CONTROL_MISMATCH/);
  const { afterRoot, planRoot } = closed(check({}));
  const plan = { ...inventory, beforeRoot, afterRoot };
  assert.equal(fencedHandoffRoot(plan), planRoot);
  return { kind: "HANDOFF", plan, planRoot };
}

function checkOrder(db, ticket, root, retired, stale) {
  const args = [db, ticket, root];
  const unused = order.describeDisposition("D01", sibling).messages[2];
  const seen = db.observeBatch([{ ticket, event: unused }], root);
  assert.deepEqual(seen.observations, ["ABSENT"]);
  assert.equal(seen.checkpoint.count, 3);
  assert.equal(closed(order.record(...args, "UNKNOWN", first)).replayed, 1);
  for (const channel of ["D01", "H01", "R01"]) {
    const changed = receipt(manifest.first, channel);
    assert.throws(() => order.record(...args, channel, changed), /BATCH_CONFLICT/);
    if (retired) assert.throws(() => order.record(...args, channel, sibling), /RESOURCE_RETIRED/);
  }
  // Check even generation one on return to the same owner. The checkpoint
  // is current and the second slot is empty, ruling out other rejection causes.
  for (const old of stale) {
    assert.throws(() => order.record(db, old, root, "D01", sibling), /STALE_WRITER/);
  }
  assert.deepEqual(db.checkpoint(), seen.checkpoint);
}

if (process.argv[2] === "--commit") {
  const { path, step } = JSON.parse(readFileSync(0, "utf8"));
  const db = openInbox(path, (step.plan ?? step).beforeRoot);
  try {
    if (step.kind === "HANDOFF") {
      assert.equal(closed(db.moveFencedBatchAt(step.plan, step.planRoot)).status, "MOVED");
    } else {
      assert.equal(step.kind, "RETIRE");
      assert.equal(closed(db.retire(step.resource, step.stop)).status, "RETIRED");
    }
  } finally {
    db.close();
  }
} else {
  test("[EXP] HERE independently reconstructed rows preserve one disposition identity", () => {
    const prefix = closed(order.describeDisposition("UNKNOWN", first));
    assert.ok(Object.isFrozen(prefix) && Object.isFrozen(prefix.messages));
    assert.ok(prefix.messages.every(Object.isFrozen));
    assert.deepEqual(prefix, pinHereOrder({ ...manifest }).describeDisposition("UNKNOWN", { ...first }));
    const other = order.describeDisposition("H01", receipt(manifest.first, "assisted"));
    assert.deepEqual(other.messages.slice(0, 2), prefix.messages.slice(0, 2));
    assert.equal(other.messages[2].effect, prefix.messages[2].effect);
    assert.notEqual(other.messages[2].evidence, prefix.messages[2].evidence);
    assert.notEqual(order.describeDisposition("D01", sibling).messages[2].effect, prefix.messages[2].effect);
    assert.throws(() => order.describeDisposition("D01", { ...first, party: id("other") }), /WRONG_ENDPOINT/);
    assert.throws(() => order.describeDisposition("D01", { ...first, slot: id("other") }), /INVALID_REVIEW/);
  });

  test("[EXP] HERE lost replies across A to B, retirement and return preserve both parcels", t => {
    const dir = mkdtempSync(join(tmpdir(), "here-order-handoff-"));
    const path = join(dir, "inbox.sqlite");
    const backup = join(dir, "before-stop.sqlite");
    const { messages } = closed(order.describeDisposition("UNKNOWN", first));
    const steps = [], stale = [];
    let db = createFencedInbox(path, 12, [resource]);
    t.after(() => {
      try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
    });
    let ticket = db.route(resource);
    let root = db.checkpoint().root;
    root = closed(order.survey(db, ticket, root)).checkpoint.root;
    root = closed(order.load(db, ticket, root)).checkpoint.root;
    root = closed(order.record(db, ticket, root, "UNKNOWN", first)).checkpoint.root;

    function move(destination, retired) {
      const step = review(path, ticket, destination, messages, root, retired);
      commitSilently(path, step);
      const observed = closed(reconcileFencedHandoffAt(path, step.plan, step.planRoot));
      assert.equal(observed.observation, "MATCH");
      assert.equal(observed.checkpoint.root, step.plan.afterRoot);
      assert.throws(() => order.record(db, ticket, root, "D01", sibling), /CHECKPOINT_MISMATCH/);
      root = step.plan.afterRoot;
      assert.throws(() => order.record(db, ticket, root, "D01", sibling), /STALE_WRITER/);
      stale.push(ticket);
      steps.push(step);
      db.close();
      db = openInbox(path, root);
      ticket = db.route(resource);
      assert.equal(ticket.owner, destination);
      assert.equal(ticket.generation, stale.length + 1);
      checkOrder(db, ticket, root, retired, stale);
    }

    move("region-1", false);
    db.close();
    copyFileSync(path, backup);
    // Positive control on a disposable fork only. Prove that the very same
    // unused sibling, ticket and receipt are eligible before the stop.
    const control = join(dir, "positive-control.sqlite");
    copyFileSync(backup, control);
    const probe = openInbox(control, root);
    try {
      const accepted = closed(order.record(probe, ticket, root, "D01", sibling));
      assert.equal(accepted.recorded, 1);
      assert.equal(accepted.checkpoint.count, 4);
    } finally { probe.close(); }
    const withdrawal = { kind: "RETIRE", resource, stop, beforeRoot: root };
    commitSilently(path, withdrawal);
    const observed = closed(reconcileRetirementAt(path, resource, stop, root));
    assert.equal(observed.observation, "MATCH");
    root = observed.checkpoint.root;
    steps.push({ ...withdrawal, afterRoot: root });
    assert.throws(() => openInbox(backup, root), /CHECKPOINT_MISMATCH/);
    db = openInbox(path, root);
    checkOrder(db, ticket, root, true, stale);
    move("region-0", true);

    const pin = fencedPathRoot(steps);
    const history = closed(reconcileFencedPathAt(path, steps, pin, root));
    assert.equal(history.observation, "MATCH");
    assert.equal(history.handoffs, 2);
    assert.equal(history.retirements, 1);
    assert.equal(history.checkpoint.count, 3);
    assert.throws(() => reconcileFencedPathAt(backup, steps, pin, root), /CHECKPOINT_MISMATCH/);
    assert.throws(() => reconcileFencedPathAt(path, steps.slice(1), pin, root), /PATH_ROOT_MISMATCH/);
    assert.equal(pin, "sha256:aa4df12f08c3edeba3706d2f539f42933985f4ec318745574c23696deb691c11");
  });
}
