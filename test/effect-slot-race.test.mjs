// [EXP] Four local Node processes, one SQLite inbox, opaque digests only.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { pinEffectSlot } from "../src/effect-slot.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const digest = key => domainHash("lifepp:scale-lab:effect-slot-race:v1", key);
const resource = digest("resource"), effect = digest("effect"), root = digest("root");
const slot = pinEffectSlot({ resource, effect });
const events = [0, 1, 2, 3].map(i => slot.event({
  root, input: digest(["input", i]), decision: digest(["decision", i])
}));

function worker(path, start, index) {
  const db = openInbox(path, start);
  const ticket = db.route(resource);
  process.once("message", signal => {
    try {
      assert.equal(signal, "go");
      process.send(db.deliver(ticket, events[index]));
    } finally { db.close(); }
  });
  process.send("ready");
}

async function race(path, start) {
  const peers = [], closed = [];
  let ready = 0;
  function launch(_, index) {
    const child = fork(new URL(import.meta.url), ["--slot-worker", path, start, String(index)], {
      execArgv: [], env: {}, timeout: 20_000, killSignal: "SIGKILL", stdio: ["ignore", "ignore", "inherit", "ipc"]
    });
    peers.push(child);
    closed.push(new Promise(resolve => child.once("close", resolve)));
    return new Promise((resolve, reject) => {
      let waiting = true, result;
      child.once("error", reject);
      child.on("message", message => {
        if (waiting && message === "ready") {
          waiting = false;
          // Every handle has verified the same empty root and obtained its ticket.
          if (++ready === events.length) for (const peer of peers) peer.send("go");
        } else if (ready === events.length && result === undefined) result = message;
        else reject(new Error("Unexpected worker message"));
      });
      child.once("close", code => {
        if (code === 0 && result !== undefined) resolve(result);
        else reject(new Error("Slot worker failed: " + index));
      });
    });
  }
  try { return await Promise.all(events.map(launch)); }
  finally {
    for (const peer of peers) if (peer.exitCode === null && peer.signalCode === null) peer.kill("SIGKILL");
    await Promise.all(closed);
  }
}

if (process.argv[2] === "--slot-worker") {
  worker(...process.argv.slice(3));
} else test("[EXP] one effect survives contention, migration and reopen with spare capacity", async t => {
  const directory = mkdtempSync(join(tmpdir(), "slot-race-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const path = join(directory, "inbox.sqlite");
  const db = createInbox(path, events.length);
  let moved, prior, outcomes, checkpoint;
  try {
    assert.equal(new Set(events.map(event => event.input)).size, events.length);
    assert.equal(new Set(events.map(event => event.evidence)).size, events.length);
    prior = db.route(resource);
    outcomes = await race(path, db.checkpoint().root);
    assert.deepEqual([...outcomes].sort(), ["CONFLICT", "CONFLICT", "CONFLICT", "RECORDED"]);
    const observed = db.observeBatch(events.map(event => ({ ticket: prior, event })), db.checkpoint().root);
    assert.equal(observed.checkpoint.count, 1);
    assert.deepEqual(observed.observations, outcomes.map(value => value === "RECORDED" ? "MATCH" : "CONFLICT"));
    moved = db.move(resource, prior, "region-2");
    checkpoint = db.checkpoint();
  } finally { db.close(); }
  const reader = openInbox(path, checkpoint.root);
  try {
    assert.deepEqual(reader.route(resource), moved);
    assert.equal(moved.generation, prior.generation + 1);
    assert.equal(checkpoint.count, 1);
    for (const [i, event] of events.entries()) {
      assert.throws(() => reader.deliver(prior, event), /STALE_WRITER/);
      assert.equal(reader.deliver(moved, event), outcomes[i] === "RECORDED" ? "REPLAY" : "CONFLICT");
    }
    assert.deepEqual(reader.checkpoint(), checkpoint);
  } finally { reader.close(); }
});
