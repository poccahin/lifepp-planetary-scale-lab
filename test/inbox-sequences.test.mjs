// [EXP] Bounded comparison with an in-memory specification. This test uses
// opaque simulated messages and no identities, authority or external effects.
import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const domain = "lifepp:scale-lab:resource-inbox:v1";
const digest = value => domainHash("lifepp:scale-lab:batch-test:v1", value);
const resource = digest("shared");
const slot = Number.parseInt(domainHash(domain + ":shard", resource).slice(7, 15), 16) % 64;
const message = (input, effect, evidence) => ({
  resource, input: digest(input), effect: digest(effect), evidence: digest(evidence)
});

const a = message(1, 3, "a");
const b = message(2, 4, "b");
const c = message(5, 6, "c");
const workload = [
  [a, a], [b, c], [c, a], [b, message(1, 4, "same effect")],
  [a, message(1, 4, "same input")], [message(1, 3, "changed")],
  "move", "stale", "reopen"
];
const probes = [a, b, c, message(1, 4, "crossed"), message(1, 3, "changed")];

function* sequences(prefix, remaining) {
  if (!remaining) yield prefix;
  else for (const op of workload) yield* sequences([...prefix, op], remaining - 1);
}

function expected(state) {
  const routes = Array.from({ length: 64 }, (_, shard) => ({
    shard, owner: "region-0", generation: 1
  }));
  Object.assign(routes[slot], { generation: state.generation, owner: state.owner });
  const messages = state.rows.slice().sort((x, y) => x.input < y.input ? -1 : 1);
  const root = domainHash(domain + ":checkpoint", { limit: 2, routes, messages });
  return { claim_label: "[EXP]", root, count: messages.length };
}

function inspect(rows, item) {
  if (rows.some(r => r.input === item.input && r.effect === item.effect && r.evidence === item.evidence)) return "MATCH";
  if (rows.some(r => r.input === item.input || r.effect === item.effect)) return "CONFLICT";
  return "ABSENT";
}

function apply(state, batch) {
  const rows = [...state.rows];
  for (const item of batch) {
    // Exact copies are idempotent. Both occupied sets include tentative rows.
    const status = inspect(rows, item);
    if (status === "MATCH") continue;
    if (status === "CONFLICT") return "BATCH_CONFLICT";
    if (rows.length === 2) return "INBOX_FULL";
    rows.push(item);
  }
  const recorded = rows.length - state.rows.length;
  state.rows = rows;
  return { claim_label: "[EXP]", recorded, replayed: batch.length - recorded, checkpoint: expected(state) };
}

test("[EXP] all 729 length-three traces agree with an independent two-row specification after every step", t => {
  const dir = mkdtempSync(join(tmpdir(), "inbox-sequences-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  let n = 0;
  for (const sequence of sequences([], 3)) {
    const path = join(dir, String(n++));
    const state = { owner: "region-0", generation: 1, rows: [] };
    let db = createInbox(path, 2);
    try {
      const oldest = db.route(resource);
      for (const op of sequence) {
        const current = db.route(resource);
        if (op === "move") {
          state.owner = state.owner === "region-0" ? "region-1" : "region-0";
          state.generation++;
          db.move(resource, current, state.owner);
        } else if (op === "reopen") {
          db.close();
          db = openInbox(path, expected(state).root);
        } else {
          const original = op === "stale";
          const events = original ? [a] : op;
          const result = original && state.generation !== 1 ? "STALE_WRITER" : apply(state, events);
          const deliver = () => db.deliverBatch(events.map(event => ({ event, ticket: original ? oldest : current })));
          if (typeof result === "string") assert.throws(deliver, { message: result });
          else assert.deepEqual(deliver(), result);
        }
        const checkpoint = expected(state);
        const ticket = db.route(resource);
        assert.deepEqual(db.observeBatch(probes.map(event => ({ ticket, event })), checkpoint.root), {
          claim_label: "[EXP]", checkpoint, observations: probes.map(event => inspect(state.rows, event))
        });
        assert.deepEqual(db.checkpoint(), checkpoint);
      }
    } finally { db.close(); }
  }
  assert.equal(n, 729);
});
