// [EXP] Local single-copy handoff of synthetic HERE receipts. No external action.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync,
  renameSync, rmSync, statSync
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { canonicalJson, domainHash } from "../src/canonical.mjs";
import { pinEffectSlot } from "../src/effect-slot.mjs";
import {
  createFencedInbox, fencedHandoffRoot, fencedPathRoot, openInbox,
  reconcileFencedHandoffAt, reconcileFencedPathAt, reviewFencedHandoff
} from "../src/resource-inbox.mjs";

const domain = "lifepp:scale-lab:here-handoff:v1";
const digest = (kind, key) => domainHash(domain + ":" + kind, key);
const scenarios = ["S01", "D02", "D01", "H01", "R01"];
const filename = "inbox.sqlite";
const label = { claim_label: "[EXP]" };

// These are distinct orders. The same order with another signing channel
// keeps the pinned resource and effect. It does not get a second slot.
function event(order, channel = "original", slot = order) {
  return pinEffectSlot({
    resource: digest("resource", order), effect: digest("effect", slot)
  }).event({
    root: digest("root", order), input: digest("input", [order, channel]),
    decision: digest("decision", [order, channel])
  });
}

const messages = scenarios.map(id => event(id));
const unused = scenarios.map(id => event(id + "/unused"));
const controls = [
  ...messages.map(({ resource }) => ({ resource, stop: null })),
  ...unused.map(({ resource }) => ({ resource, stop: digest("stop", resource) }))
];
const tickets = db => controls.map(({ resource }) => db.route(resource));
const batch = (db, rows) => rows.map(event => ({ ticket: db.route(event.resource), event }));

function closed(result) {
  assert.equal(result.claim_label, "[EXP]");
  for (const key of ["executionAuthorized", "retryAuthorized", "productionAuthorized"]) {
    assert.equal(result[key], false);
  }
  return result;
}

function run(cwd, role, request = {}) {
  const child = spawnSync(process.execPath, [fileURLToPath(import.meta.url), "--worker", role], {
    cwd, env: {}, encoding: "utf8", input: canonicalJson(request), timeout: 20_000
  });
  assert.ifError(child.error);
  assert.equal(child.status, 0, child.stderr);
  if (role === "drop-before" || role === "drop-after") {
    assert.equal(child.stdout, "");
    return;
  }
  return JSON.parse(child.stdout);
}

function seed(db) {
  const initial = db.deliverBatchAt(batch(db, messages), db.checkpoint().root);
  assert.equal(initial.recorded, scenarios.length);
  assert.equal(initial.replayed, 0);
  const prior = db.observeBatch(batch(db, unused), initial.checkpoint.root);
  assert.deepEqual(prior.observations, unused.map(() => "ABSENT"));
  const steps = controls.filter(c => c.stop).map(({ resource, stop }) => {
    const beforeRoot = db.checkpoint().root;
    const result = closed(db.retire(resource, stop));
    assert.equal(result.status, "RETIRED");
    return { kind: "RETIRE", resource, stop, beforeRoot, afterRoot: result.checkpoint.root };
  });
  return { ...label, steps, routes: tickets(db), root: db.checkpoint().root };
}

function staleProbe(db, oldRoutes) {
  for (const [i, id] of scenarios.entries()) {
    // A distinct input and effect rule out a duplicate as the reason for rejection.
    const fresh = event(id, "fresh", id + "/new");
    assert.throws(() => db.deliver(oldRoutes[i], fresh), /STALE_WRITER/);
  }
}

function worker(role, request) {
  const db = role === "seed"
    ? createFencedInbox(filename, 32, controls.map(c => c.resource))
    : openInbox(filename, request.root);
  try {
    if (role === "seed") return seed(db);
    const { root, step, previous, owner } = request;
    if (role === "drop-before") return;
    if (role === "drop-after") {
      const moved = closed(db.moveFencedBatchAt(step.plan, step.planRoot));
      assert.equal(moved.status, "MOVED");
      return; // Deliberately withhold the acknowledgement.
    }
    if (role === "old-writer") {
      const oldRoutes = tickets(db);
      // Hold this original handle across a commit by a different process.
      run(process.cwd(), "drop-after", { root, step });
      staleProbe(db, oldRoutes);
      assert.equal(db.checkpoint().root, step.plan.afterRoot);
      return { ...label, staleRejected: scenarios.length };
    }

    assert.equal(role, "verify");
    const routes = tickets(db);
    for (const route of routes) {
      assert.equal(route.owner, owner);
      assert.equal(route.generation, previous.length + 1);
    }
    for (const old of previous) staleProbe(db, old);
    const history = db.observeBatch(batch(db, messages), root);
    assert.deepEqual(history.observations, scenarios.map(() => "MATCH"));
    const cases = scenarios.map((id, i) => {
      const ticket = routes[i];
      const replay = db.deliver(ticket, messages[i]);
      const alternate = id === "D01" ? "H01" : id === "H01" ? "D01" : "alternate";
      const sameEffect = db.deliver(ticket, event(id, alternate));
      const sameInput = db.deliver(ticket, event(id, "original", id + "/new"));
      assert.equal(replay, "REPLAY");
      assert.equal(sameEffect, "CONFLICT");
      assert.equal(sameInput, "CONFLICT");
      assert.throws(() => db.deliver(db.route(unused[i].resource), unused[i]), /RESOURCE_RETIRED/);
      return { ...label, id, history: history.observations[i], replay, sameEffect, sameInput,
        unspentStop: "RESOURCE_RETIRED", staleGenerationsRejected: previous.length };
    });
    const checkpoint = db.checkpoint();
    assert.equal(checkpoint.root, root);
    assert.equal(checkpoint.count, scenarios.length);
    return { ...label, routes, cases, checkpoint };
  } finally {
    db.close();
  }
}

function prepare(path, routes, beforeRoot, destination) {
  const moves = new Map();
  for (const [i, ticket] of routes.entries()) {
    moves.set(ticket.shard, { resource: controls[i].resource, ticket, destination });
  }
  const inventory = { moves: [...moves.values()], controls, messages };
  assert.throws(() => reviewFencedHandoff(path, {
    ...inventory, messages: messages.slice(1)
  }, beforeRoot), /MANIFEST_MISMATCH/);
  const pins = closed(reviewFencedHandoff(path, inventory, beforeRoot));
  const plan = { ...inventory, beforeRoot, afterRoot: pins.afterRoot };
  assert.equal(fencedHandoffRoot(plan), pins.planRoot);
  return { kind: "HANDOFF", plan, planRoot: pins.planRoot };
}

function assertDrained(path) {
  // Test controls every process. Only move a closed file after all writers exit.
  for (const suffix of ["-wal", "-journal"]) {
    if (existsSync(path + suffix)) assert.equal(statSync(path + suffix).size, 0);
  }
}

function experiment(dir) {
  const [a, b, back] = ["A", "B", "A-return"].map(name => {
    const path = join(dir, name);
    mkdirSync(path);
    return path;
  });
  let source = a;
  const dbFile = () => join(source, filename);
  let { steps, routes, root } = run(source, "seed");
  const previous = [], legs = [];
  for (const [target, owner] of [[b, "region-1"], [back, "region-0"]]) {
    const path = dbFile();
    const archive = join(source, "stale.sqlite");
    assertDrained(path);
    copyFileSync(path, archive);
    const step = prepare(path, routes, root, owner);
    const { staleRejected } = run(source, "old-writer", { root, step });
    const recovery = closed(reconcileFencedHandoffAt(path, step.plan, step.planRoot));
    assert.equal(recovery.observation, "MATCH");
    root = step.plan.afterRoot;
    assert.throws(() => openInbox(archive, root), /CHECKPOINT_MISMATCH/);
    assertDrained(path);
    const next = join(target, filename);
    assert.equal(existsSync(next), false);
    renameSync(path, next);
    assert.equal(existsSync(path), false);

    steps.push(step);
    previous.push(routes);
    source = target;
    const checked = run(target, "verify", { root, previous, owner });
    routes = checked.routes;
    legs.push({ ...label, owner, generation: routes[0].generation, staleRejected,
      planRoot: step.planRoot, droppedCommitReply: recovery.observation,
      staleCopyRejected: true, checkpoint: checked.checkpoint, cases: checked.cases });
  }

  // Independent third attempt: a missing reply with no committed handoff.
  // Reconcile the pinned plan read-only, then stop. Never dispatch it again.
  const pending = prepare(dbFile(), routes, root, "region-2");
  run(source, "drop-before", { root, step: pending });
  const missing = closed(reconcileFencedHandoffAt(dbFile(), pending.plan, pending.planRoot));
  assert.equal(missing.observation, "UNKNOWN");
  assert.equal(missing.checkpoint.root, root);
  const pathRoot = fencedPathRoot(steps);
  const history = closed(reconcileFencedPathAt(dbFile(), steps, pathRoot, root));
  assert.equal(history.observation, "MATCH");
  assert.equal(history.handoffs, 2);
  assert.equal(history.retirements, scenarios.length);
  assert.equal(history.checkpoint.count, scenarios.length);
  const report = { ...label, scope: "SINGLE_HOST_OFFLINE_RELOCATION", scenarios, legs,
    droppedPrecommitReply: missing, history, externalOutcome: "UNKNOWN",
    executionAuthorized: false, retryAuthorized: false, productionAuthorized: false };
  return { ...report, reportRoot: digest("report", report) };
}

function check() {
  const dir = mkdtempSync(join(tmpdir(), "here-handoff-"));
  try {
    return experiment(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

if (process.argv[2] === "--worker") {
  const response = worker(process.argv[3], JSON.parse(readFileSync(0, "utf8")));
  if (response) process.stdout.write(canonicalJson(response));
} else if (process.argv[2] === "--report") {
  process.stdout.write(canonicalJson(check()));
} else {
  const { test } = await import("node:test");
  test("[EXP] HERE A to B and back preserves five slots and five unspent stops", () => {
    const sample = check();
    assert.deepEqual(sample, check());
    assert.equal(sample.reportRoot, "sha256:058456c0873195353e8bbf2c33a9a0304ff1973c1570bcc9441fbbe35ebd05c3");
  });
}
