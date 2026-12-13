// [EXP] Independent local Node processes, one SQLite file, synthetic digests only.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createFencedInbox, createInbox, openInbox, reconcileRetirementAt } from "../src/resource-inbox.mjs";

const hash = name => domainHash("lifepp:scale-lab:retirement-race:v1", name);
const resource = hash("resource");
const stop = hash("stop"), alternate = hash("alternate");
const [first, second, extra] = [1, 2, 3].map(n => ({
  resource, input: hash(["input", n]), effect: hash(["effect", n]), evidence: hash(["evidence", n])
}));
const dropped = 73;
const empty = "sha256:" + "0".repeat(64);
const routes = Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 }));
const flags = { claim_label: "[EXP]", executionAuthorized: false, retryAuthorized: false, productionAuthorized: false };

// Derive both possible serial histories independently, including all untouched
// shards. Never open the contested file unpinned to guess a recovery checkpoint.
function expectedPin(marker, delivered = false) {
  const messages = delivered ? [first, second].sort((a, b) => a.input < b.input ? -1 : 1) : [first];
  const fences = [{ resource, stop: marker }];
  const root = domainHash("lifepp:scale-lab:resource-inbox:v1:fenced-checkpoint", { limit: 3, routes, messages, fences });
  return { claim_label: "[EXP]", root, count: messages.length };
}

function worker(path, root, operation) {
  const db = openInbox(path, root);
  const ticket = db.route(resource);
  process.once("message", signal => {
    assert.equal(signal, "go");
    let result;
    try {
      if (operation === "deliver") {
        const status = db.deliver(ticket, second);
        assert.equal(status, "RECORDED");
        result = { claim_label: "[EXP]", status };
      } else {
        result = db.retire(resource, operation === "alternate" ? alternate : stop);
        assert.equal(result.claim_label, "[EXP]");
        if (operation === "drop") {
          assert.equal(result.status, "RETIRED");
          process.exit(dropped); // Committed, no IPC reply and no graceful close.
        }
      }
    } catch (error) {
      assert.equal(error.message, operation === "deliver" ? "RESOURCE_RETIRED" : "STOP_CONFLICT");
      result = { claim_label: "[EXP]", status: error.message };
    } finally { db.close(); }
    process.send(result);
  });
  process.send("ready");
}

async function race(path, root, operations) {
  const peers = [], exits = [];
  let ready = 0;
  function launch(operation) {
    const peer = fork(new URL(import.meta.url), ["--retirement-worker", path, root, operation], {
      execArgv: [], env: {}, stdio: ["ignore", "ignore", "inherit", "ipc"], timeout: 20000, killSignal: "SIGKILL"
    });
    peers.push(peer);
    exits.push(new Promise(resolve => peer.once("close", resolve)));
    return new Promise((resolve, reject) => {
      let opened = false, result;
      peer.once("error", reject);
      peer.on("message", message => {
        if (!opened && message === "ready") {
          opened = true;
          // Both workers pin the same prefix and fetch tickets before either writes.
          if (++ready === operations.length) for (const other of peers) other.send("go");
        } else if (opened && ready === operations.length && result === undefined) result = message;
        else reject(new Error("Unexpected worker message"));
      });
      peer.once("close", code => {
        if (opened && operation === "drop" && code === dropped && result === undefined) resolve(null);
        else if (opened && code === 0 && result?.claim_label === "[EXP]") resolve(result);
        else reject(new Error("Retirement worker failed: " + operation + ":" + code));
      });
    });
  }
  try { return await Promise.all(operations.map(launch)); }
  finally {
    for (const peer of peers) if (peer.exitCode === null && peer.signalCode === null) peer.kill("SIGKILL");
    await Promise.all(exits);
  }
}

function setup(t) {
  const dir = mkdtempSync(join(tmpdir(), "scale-retirement-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, "race.sqlite");
  const db = createFencedInbox(path, 3, [resource]);
  try {
    const ticket = db.route(resource);
    assert.equal(db.deliver(ticket, first), "RECORDED");
    const checkpoint = expectedPin(empty);
    assert.deepEqual(db.checkpoint(), checkpoint);
    return { path, ticket, checkpoint };
  } finally { db.close(); }
}

if (process.argv[2] === "--retirement-worker") {
  worker(...process.argv.slice(3));
} else {
  for (const operation of ["stop", "drop"]) {
    test("[EXP] retirement and second delivery match one serial order, reply " +
      (operation === "drop" ? "lost" : "observed"), async t => {
      const { path, ticket, checkpoint } = setup(t);
      assert.deepEqual(reconcileRetirementAt(path, resource, stop, checkpoint.root),
        { ...flags, checkpoint, observation: "UNKNOWN" });
      const [receipt, delivery] = await race(path, checkpoint.root, [operation, "deliver"]);
      assert.ok(["RECORDED", "RESOURCE_RETIRED"].includes(delivery.status));
      const recorded = delivery.status === "RECORDED";
      const expected = expectedPin(stop, recorded);
      if (operation === "drop") assert.equal(receipt, null);
      else assert.deepEqual(receipt, { ...flags, status: "RETIRED", checkpoint: expected });
      // A lost reply is reconciled without resubmission. A delivery before
      // retirement changes the predecessor, even if the stop digest matches.
      assert.throws(() => reconcileRetirementAt(path, resource, stop, expectedPin(empty, !recorded).root), /CHECKPOINT_MISMATCH/);
      assert.deepEqual(reconcileRetirementAt(path, resource, stop, expectedPin(empty, recorded).root),
        { ...flags, checkpoint: expected, observation: "MATCH" });
      assert.throws(() => openInbox(path, checkpoint.root), /CHECKPOINT_MISMATCH/);
      const db = openInbox(path, expected.root);
      let moved, returned, pin;
      try {
        assert.deepEqual(db.checkpoint(), expected);
        assert.equal(expected.count, recorded ? 2 : 1);
        assert.throws(() => db.deliver(ticket, extra), /RESOURCE_RETIRED/);
        assert.equal(db.deliver(ticket, first), "REPLAY");
        assert.equal(db.deliver(ticket, { ...first, evidence: hash("different") }), "CONFLICT");
        if (recorded) assert.equal(db.deliver(ticket, second), "REPLAY");
        else assert.throws(() => db.deliver(ticket, second), /RESOURCE_RETIRED/);
        assert.deepEqual(db.checkpoint(), expected);
        moved = db.move(resource, ticket, "region-3");
        returned = db.move(resource, moved, ticket.owner);
        pin = db.checkpoint();
      } finally { db.close(); }
      const reopened = openInbox(path, pin.root);
      try {
        assert.equal(returned.generation, ticket.generation + 2);
        for (const old of [ticket, moved]) {
          assert.throws(() => reopened.deliver(old, first), /STALE_WRITER/);
          assert.throws(() => reopened.deliver(old, extra), /STALE_WRITER/);
        }
        assert.equal(reopened.deliver(returned, first), "REPLAY");
        assert.throws(() => reopened.deliverBatchAt([{ ticket: returned, event: extra }], pin.root), /RESOURCE_RETIRED/);
        assert.deepEqual(reopened.checkpoint(), pin);
      } finally { reopened.close(); }
    });
  }

  for (const competing of ["stop", "alternate"]) {
    test("[EXP] concurrent retirement markers are recorded once, contender " + competing, async t => {
      const { path, ticket, checkpoint } = setup(t);
      const results = await race(path, checkpoint.root, ["stop", competing]);
      const winner = results.findIndex(r => r.status === "RETIRED");
      assert.ok(winner >= 0);
      const marker = winner === 1 && competing === "alternate" ? alternate : stop;
      const expected = expectedPin(marker);
      assert.deepEqual(results[winner].checkpoint, expected);
      const other = results[1 - winner];
      assert.equal(other.status, competing === "stop" ? "REPLAY" : "STOP_CONFLICT");
      if (competing === "stop") assert.deepEqual(other.checkpoint, expected);
      const db = openInbox(path, expected.root);
      try {
        assert.equal(db.retire(resource, marker).status, "REPLAY");
        assert.throws(() => db.retire(resource, marker === stop ? alternate : stop), /STOP_CONFLICT/);
        assert.throws(() => db.deliver(ticket, second), /RESOURCE_RETIRED/);
        assert.deepEqual(db.checkpoint(), expected);
      } finally { db.close(); }
    });
  }

  test("[EXP] legacy inbox checkpoints retain the original domain and row encoding", t => {
    const dir = mkdtempSync(join(tmpdir(), "scale-legacy-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const path = join(dir, "v1.sqlite");
    const root = domainHash("lifepp:scale-lab:resource-inbox:v1:checkpoint", { limit: 3, routes, messages: [first] });
    const db = createInbox(path, 3);
    try {
      assert.equal(db.deliver(db.route(resource), first), "RECORDED");
      assert.deepEqual(db.checkpoint(), { claim_label: "[EXP]", root, count: 1 });
    } finally { db.close(); }
    const reader = openInbox(path, root);
    try {
      assert.equal(reader.deliver(reader.route(resource), first), "REPLAY");
      assert.equal(reader.checkpoint().root, root);
    } finally { reader.close(); }
  });
}
