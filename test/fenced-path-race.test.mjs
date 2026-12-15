// [EXP] Local processes, one fenced inbox and opaque digests only.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { canonicalJson, domainHash } from "../src/canonical.mjs";
import {
  createFencedInbox, fencedHandoffRoot, fencedPathRoot, openInbox, reconcileFencedPathAt
} from "../src/resource-inbox.mjs";

const domain = "lifepp:scale-lab:resource-inbox:v1";
const hash = value => domainHash("lifepp:scale-lab:fenced-path-race:v1", value);
const shard = resource => Number.parseInt(domainHash(domain + ":shard", resource).slice(7, 15), 16) % 64;
const [active, idle] = [0, 57].map(n => hash(["resource", n]));
const event = (resource, n) => ({
  resource, input: hash(["input", n]), effect: hash(["effect", n]), evidence: hash(["evidence", n])
});
const prior = event(active, 0);

// Derive every checkpoint independently of the file, including the original
// owner's return at a later generation and the cell with no retained message.
function state(owner, generation, idleStop = null, activeStop = null) {
  const routes = Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 }));
  const route = { shard: shard(active), owner, generation };
  routes[route.shard] = route;
  const controls = [{ resource: idle, stop: idleStop }, { resource: active, stop: activeStop }];
  const fences = controls.map(({ resource, stop }) => ({ resource, stop: stop ?? "sha256:" + "0".repeat(64) }))
    .sort((a, b) => a.resource < b.resource ? -1 : 1);
  const root = domainHash(domain + ":fenced-checkpoint", { limit: 3, routes, messages: [prior], fences });
  return { ticket: { claim_label: "[EXP]", ...route }, controls, root };
}

function handoff(before, after) {
  const moves = [{ resource: active, ticket: before.ticket, destination: after.ticket.owner }];
  const plan = { moves, messages: [prior], controls: before.controls, beforeRoot: before.root, afterRoot: after.root };
  return { kind: "HANDOFF", plan, planRoot: fencedHandoffRoot(plan) };
}

function peer(mode, payload, code) {
  const child = spawnSync(process.execPath, [fileURLToPath(import.meta.url), mode], {
    env: {}, encoding: "utf8", input: canonicalJson(payload), timeout: 20000, killSignal: "SIGKILL"
  });
  assert.ifError(child.error);
  assert.equal(child.status, code, child.stderr);
  return child.stdout;
}

if (process.argv[2] === "--commit") {
  const { path, step } = JSON.parse(readFileSync(0, "utf8"));
  const db = openInbox(path, (step.plan ?? step).beforeRoot);
  if (step.kind === "HANDOFF") assert.equal(db.moveFencedBatchAt(step.plan, step.planRoot).status, "MOVED");
  else assert.equal(db.retire(step.resource, step.stop).status, "RETIRED");
  process.exit(73); // No reply or graceful close after the commit.
} else if (process.argv[2] === "--recover") {
  const { path, stale, steps, pathRoot, latestRoot } = JSON.parse(readFileSync(0, "utf8"));
  const result = reconcileFencedPathAt(path, steps, pathRoot, latestRoot);
  assert.ok(Object.isFrozen(result) && Object.isFrozen(result.checkpoint));
  assert.throws(() => reconcileFencedPathAt(stale, steps, pathRoot, latestRoot), /CHECKPOINT_MISMATCH/);
  process.stdout.write(canonicalJson(result));
} else {
  test("[EXP] cold recovery after silent stops and handoffs rejects a stale prefix without retry", t => {
    assert.equal(shard(idle), shard(active));
    const stopIdle = hash("stop-idle"), stopActive = hash("stop-active");
    const initial = state("region-0", 1), first = state("region-1", 2);
    const stopped = state("region-1", 2, stopIdle), second = state("region-2", 3, stopIdle);
    const both = state("region-2", 3, stopIdle, stopActive), latest = state("region-0", 4, stopIdle, stopActive);
    const steps = [
      handoff(initial, first),
      { kind: "RETIRE", resource: idle, stop: stopIdle, beforeRoot: first.root, afterRoot: stopped.root },
      handoff(stopped, second),
      { kind: "RETIRE", resource: active, stop: stopActive, beforeRoot: second.root, afterRoot: both.root },
      handoff(both, latest)
    ];
    const pathRoot = fencedPathRoot(steps);
    const dir = mkdtempSync(join(tmpdir(), "fenced-path-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const path = join(dir, "inbox.sqlite"), stale = join(dir, "prefix.sqlite");
    const db = createFencedInbox(path, 3, [active, idle]);
    try {
      assert.equal(db.deliver(initial.ticket, prior), "RECORDED");
      assert.equal(db.moveFencedBatchAt(steps[0].plan, steps[0].planRoot).checkpoint.root, first.root);
    } finally { db.close(); }
    copyFileSync(path, stale); // A valid prefix copied with the last writer closed.

    // Each process receives its own pinned transition once. The cold reader
    // gets only the retained path and pins, with no writer open for recovery.
    for (const step of steps.slice(1)) assert.equal(peer("--commit", { path, step }, 73), "");
    const result = JSON.parse(peer("--recover", { path, stale, steps, pathRoot, latestRoot: latest.root }, 0));
    const checkpoint = { claim_label: "[EXP]", root: latest.root, count: 1 };
    assert.deepEqual(result, { claim_label: "[EXP]", observation: "MATCH", checkpoint, pathRoot,
      handoffs: 3, retirements: 2, executionAuthorized: false, retryAuthorized: false, productionAuthorized: false });

    openInbox(stale, first.root).close(); // Rejection left the older checkpoint intact.
    const writer = openInbox(path, latest.root);
    try {
      assert.throws(() => writer.deliver(initial.ticket, event(active, 2)), /STALE_WRITER/);
      for (const resource of [active, idle]) {
        const ticket = writer.route(resource);
        assert.deepEqual(ticket, latest.ticket);
        assert.throws(() => writer.deliver(ticket, event(resource, 1)), /RESOURCE_RETIRED/);
      }
      assert.deepEqual(writer.checkpoint(), checkpoint);
    } finally { writer.close(); }
  });
}
