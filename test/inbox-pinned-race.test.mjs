// [EXP] Two local processes contend on one SQLite file using opaque digests.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const domain = "lifepp:scale-lab:resource-inbox:v1";
const digest = (key, n) => domainHash("lifepp:scale-lab:inbox-pinned-race:v1", [key, n]);
function ticket(resource) {
  const shard = Number.parseInt(domainHash(domain + ":shard", resource).slice(7, 15), 16) % 64;
  return { claim_label: "[EXP]", shard, owner: "region-0", generation: 1 };
}
const items = [0, 1].map(n => {
  const resource = digest("resource", n);
  return { ticket: ticket(resource), event: {
    resource, input: digest("input", n), effect: digest("effect", n), evidence: digest("body", n)
  } };
});
const moves = [2, 4].map(n => {
  const resource = digest("resource", n);
  return { resource, ticket: ticket(resource), destination: "region-" + n };
});
const tickets = moves.map(move => ({ ...move.ticket, owner: move.destination, generation: 2 }));

// Model the entire file, including all untouched routes, independently of either peer.
function expected(delivered, moved) {
  const routes = Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 }));
  if (moved) for (const { shard, owner, generation } of tickets) routes[shard] = { shard, owner, generation };
  const messages = delivered ? items.map(item => item.event).sort((a, b) => a.resource < b.resource ? -1 : 1) : [];
  const root = domainHash(domain + ":checkpoint", { limit: 2, routes, messages });
  return { claim_label: "[EXP]", root, count: messages.length };
}
const start = expected(false, false);

function peer(path, operation) {
  const inbox = openInbox(path, start.root);
  process.once("message", signal => {
    assert.equal(signal, "go");
    let result;
    try {
      result = operation === "deliver" ? inbox.deliverBatchAt(items, start.root) : inbox.moveBatchAt(moves, start.root);
    } catch (error) {
      assert.equal(error.message, "CHECKPOINT_MISMATCH");
      result = { claim_label: "[EXP]", error: error.message };
    } finally { inbox.close(); }
    process.send(result);
  });
  process.send("ready");
}

async function race(path) {
  const peers = [];
  let waiting = 0;
  function launch(operation) {
    const child = fork(fileURLToPath(import.meta.url), ["--race-peer", path, operation], {
      env: {}, execArgv: [], timeout: 20_000, killSignal: "SIGKILL", stdio: ["ignore", "ignore", "inherit", "ipc"]
    });
    peers.push(child);
    return new Promise((resolve, reject) => {
      let ready = false, result;
      child.once("error", reject);
      child.on("message", data => {
        if (data === "ready" && !ready) {
          ready = true;
          // Both handles have opened and verified the identical starting root.
          if (++waiting === 2) for (const participant of peers) participant.send("go");
        } else result = data;
      });
      child.once("close", code => {
        if (code === 0 && ready && result) resolve(result);
        else reject(new Error("RACE_PEER_FAILED:" + operation + ":" + code));
      });
    });
  }
  try { return await Promise.all([launch("deliver"), launch("move")]); }
  finally {
    for (const child of peers) if (child.exitCode === null && child.signalCode === null) child.kill();
  }
}

if (process.argv[2] === "--race-peer") {
  peer(process.argv[3], process.argv[4]);
} else test("[EXP] disjoint delivery and migration cannot both commit against one file root", async t => {
  assert.equal(new Set([...items, ...moves].map(row => row.ticket.shard)).size, 4);
  const directory = mkdtempSync(join(tmpdir(), "inbox-race-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const path = join(directory, "race.sqlite");
  createInbox(path, 2).close();
  const [delivery, migration] = await race(path);
  const delivered = delivery.recorded === 2;
  const tip = expected(delivered, !delivered);
  const refused = { claim_label: "[EXP]", error: "CHECKPOINT_MISMATCH" };
  const recorded = checkpoint => ({ claim_label: "[EXP]", recorded: 2, replayed: 0, checkpoint });
  const moved = checkpoint => ({ claim_label: "[EXP]", tickets, checkpoint });
  assert.deepEqual(delivery, delivered ? recorded(tip) : refused);
  assert.deepEqual(migration, delivered ? refused : moved(tip));

  const reader = openInbox(path, tip.root);
  try {
    const observations = reader.observeBatch(items, tip.root).observations;
    assert.deepEqual(observations, delivered ? ["MATCH", "MATCH"] : ["ABSENT", "ABSENT"]);
    for (const item of items) assert.deepEqual(reader.route(item.event.resource), item.ticket);
    moves.forEach((move, i) => assert.deepEqual(reader.route(move.resource), delivered ? move.ticket : tickets[i]));
    // The losing batch still has valid tickets. Change only its expected checkpoint.
    const complete = expected(true, true);
    if (delivered) assert.deepEqual(reader.moveBatchAt(moves, tip.root), moved(complete));
    else assert.deepEqual(reader.deliverBatchAt(items, tip.root), recorded(complete));
    assert.deepEqual(reader.checkpoint(), complete);
  } finally { reader.close(); }
});
