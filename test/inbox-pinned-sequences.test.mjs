// [EXP] Finite local model over opaque digests, with no external effects.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const domain = "lifepp:scale-lab:resource-inbox:v1";
const digest = value => domainHash("lifepp:scale-lab:pinned-sequences:v1", value);
const shard = resource => Number.parseInt(domainHash(domain + ":shard", resource).slice(7, 15), 16) % 64;
const left = digest(0), right = digest(1), alias = digest(78);
const limit = 4;
const event = (resource, n) => ({
  resource, input: digest(["input", n]), effect: digest(["effect", n]), evidence: digest(["body", n])
});
const a = event(left, 0), b = event(right, 0), c = event(left, 1), d = event(right, 1);
const initial = {
  routes: Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 })),
  messages: []
};
const ticket = (state, resource) => ({ claim_label: "[EXP]", ...state.routes[shard(resource)] });

function checkpoint({ routes, messages }) {
  const sorted = [...messages].sort((x, y) => {
    const key = x.resource === y.resource ? "input" : "resource";
    return x[key] < y[key] ? -1 : x[key] > y[key] ? 1 : 0;
  });
  const root = domainHash(domain + ":checkpoint", { limit, routes, messages: sorted });
  return { claim_label: "[EXP]", root, count: messages.length };
}

// Only the model supplies pins and routes. An original pin can still be current
// after a restart, and an original owner can return with a different generation.
function request(op, state) {
  const root = checkpoint(op.startsWith("old-pin") ? initial : state).root;
  const deliver = (...events) => ({ root, method: "deliverBatchAt", items: events.map(event => ({
    event, ticket: ticket(op.endsWith("ticket") && event === a ? initial : state, event.resource)
  })) });
  const move = (resource, region) => {
    const current = ticket(state, resource);
    const destination = current.owner === "region-0" ? region : "region-0";
    return { resource, ticket: current, destination };
  };
  const second = move(left, "region-1");
  const transfer = last => ({ root, method: "moveBatchAt", items: [move(right, "region-2"), last] });
  switch (op) {
    case "pair": return deliver(b, a, b);
    case "single": return deliver(c);
    case "move": return transfer(second);
    case "input": return deliver(d, a, { ...a, effect: digest("other") });
    case "effect": return deliver(d, a, { ...a, input: digest("other") });
    case "full": return deliver(d, event(left, 2), event(right, 2), event(left, 3), event(right, 3));
    case "deliver-ticket":
    case "old-pin-deliver-ticket": return deliver(d, a);
    case "move-ticket":
    case "old-pin-move-ticket": return transfer({ ...second, ticket: ticket(initial, left) });
    case "old-pin-conflict": return deliver(d, a, { ...a, evidence: digest("changed") });
    case "old-pin-same":
    case "same": return transfer({ ...second, destination: second.ticket.owner });
    case "old-pin-duplicate":
    case "duplicate": return { root, method: "moveBatchAt", items: [second, move(alias, "region-3")] };
    default: assert.fail(op);
  }
}

// Work on tentative arrays so a late refusal never mutates the reference state.
function predict(state, { method, items, root }) {
  if (root !== checkpoint(state).root) return "CHECKPOINT_MISMATCH";
  const next = { routes: [...state.routes], messages: [...state.messages] };
  const tickets = [];
  for (const item of items) {
    const resource = item.event?.resource ?? item.resource;
    const route = state.routes[shard(resource)];
    if (item.ticket.owner !== route.owner || item.ticket.generation !== route.generation ||
        item.ticket.shard !== route.shard) return "STALE_WRITER";
    if (method === "moveBatchAt") {
      if (tickets.some(t => t.shard === route.shard)) return "DUPLICATE_SHARD";
      if (item.destination === route.owner) return "SAME_OWNER";
      next.routes[route.shard] = { ...route, owner: item.destination, generation: route.generation + 1 };
      tickets.push(ticket(next, resource));
      continue;
    }
    const { input, effect, evidence } = item.event;
    const rows = next.messages.filter(m => m.resource === resource);
    if (rows.some(m => m.input === input && m.effect === effect && m.evidence === evidence)) continue;
    if (rows.some(m => m.input === input || m.effect === effect)) return "BATCH_CONFLICT";
    if (next.messages.length === limit) return "INBOX_FULL";
    next.messages.push(item.event);
  }
  const recorded = next.messages.length - state.messages.length;
  const detail = tickets.length ? { tickets } : { recorded, replayed: items.length - recorded };
  return { next, result: { claim_label: "[EXP]", ...detail, checkpoint: checkpoint(next) } };
}

const setup = ["pair", "single", "move", "restart"];
const probes = [...setup, "input", "effect", "full", "deliver-ticket", "move-ticket", "same", "duplicate",
  "old-pin-deliver-ticket", "old-pin-move-ticket", "old-pin-conflict", "old-pin-same", "old-pin-duplicate"];

test("[EXP] 256 pinned two-shard traces match the model through restart", t => {
  assert.ok(shard(right) > shard(left)); // Transfers deliberately run in reverse shard order.
  assert.equal(shard(alias), shard(left));
  const dir = mkdtempSync(join(tmpdir(), "pinned-sequences-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  let n = 0;
  for (const first of setup) for (const second of setup) for (const probe of probes) {
    const path = join(dir, String(n++));
    let db = createInbox(path, limit);
    let state = initial;
    const trace = [first, second, probe, "restart"];
    try {
      for (const op of trace) {
        const context = trace.join(" / ") + " at " + op;
        if (op === "restart") {
          db.close();
          db = null;
          db = openInbox(path, checkpoint(state).root);
        } else {
          const action = request(op, state);
          const expected = predict(state, action);
          const run = () => db[action.method](structuredClone(action.items), action.root);
          if (typeof expected === "string") {
            assert.throws(run, { message: expected }, context);
          } else {
            const result = run();
            assert.deepEqual(result, expected.result, context);
            assert.ok(Object.isFrozen(result) && Object.isFrozen(result.checkpoint), context);
            if (result.tickets) assert.ok([result.tickets, ...result.tickets].every(Object.isFrozen), context);
            state = expected.next;
          }
        }
        assert.deepEqual(db.checkpoint(), checkpoint(state), context);
        for (const resource of [left, right]) assert.deepEqual(db.route(resource), ticket(state, resource), context);
      }
    } finally { db?.close(); }
  }
  assert.equal(n, 256);
});
