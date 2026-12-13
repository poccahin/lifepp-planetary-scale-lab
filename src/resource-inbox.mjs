// [EXP] Single-host inbox. A delivery only records opaque digests. It cannot
// authorize work, release a reservation, or trigger an external effect.
import { closeSync, lstatSync, openSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { domainHash } from "./canonical.mjs";

const DOMAIN = "lifepp:scale-lab:resource-inbox:v1";
const SHARDS = 64;
const MAX_ROWS = 4096;
const MAX_BATCH = 64;
const fields = ["resource", "input", "effect", "evidence"];

function need(ok, reason) {
  if (!ok) throw new Error(reason);
}

function digest(value) {
  need(typeof value === "string" && /^sha256:[0-9a-f]{64}$/.test(value), "INVALID_DIGEST");
  return value;
}

function region(value) {
  need(typeof value === "string" && /^region-[0-5]$/.test(value), "INVALID_REGION");
  return value;
}

function shardOf(resource) {
  const hash = domainHash(DOMAIN + ":shard", digest(resource));
  return Number.parseInt(hash.slice(7, 15), 16) % SHARDS;
}

function eventRoots(event) {
  need(event && Object.getPrototypeOf(event) === Object.prototype, "INVALID_DELIVERY");
  const descriptors = Object.getOwnPropertyDescriptors(event);
  need(Reflect.ownKeys(descriptors).length === fields.length, "INVALID_DELIVERY");
  return fields.map(key => digest(descriptors[key]?.value));
}

// Snapshot plain data before opening the transaction. Do not run iterators,
// getters or user callbacks while the writer lock is held.
function batchFields(value, names) {
  need(value && Object.getPrototypeOf(value) === Object.prototype, "INVALID_BATCH");
  const props = Object.getOwnPropertyDescriptors(value);
  need(Reflect.ownKeys(props).length === names.length, "INVALID_BATCH");
  return names.map(name => {
    const descriptor = props[name];
    need(descriptor?.enumerable && Object.hasOwn(descriptor, "value"), "INVALID_BATCH");
    return descriptor.value;
  });
}

function snapshotTicket(ticket) {
  const [label, shard, owner, generation] =
    batchFields(ticket, ["claim_label", "shard", "owner", "generation"]);
  need(label === "[EXP]" && Number.isSafeInteger(shard) && !Object.is(shard, -0) && shard >= 0 && shard < SHARDS &&
    Number.isSafeInteger(generation) && generation > 0, "INVALID_TICKET");
  return { shard, owner: region(owner), generation };
}

function snapshotList(items, decode, maxSize = MAX_BATCH) {
  need(Array.isArray(items) && Object.getPrototypeOf(items) === Array.prototype, "INVALID_BATCH");
  const size = items.length;
  need(size > 0 && size <= maxSize && Reflect.ownKeys(items).length === size + 1, "INVALID_BATCH");
  const batch = [];
  for (let index = 0; index < size; index++) {
    const item = Object.getOwnPropertyDescriptor(items, index);
    need(item?.enumerable && Object.hasOwn(item, "value"), "INVALID_BATCH");
    batch.push(decode(item.value));
  }
  return batch;
}

function snapshotBatch(items) {
  return snapshotList(items, item => {
    const [ticket, event] = batchFields(item, ["ticket", "event"]);
    return { ticket: snapshotTicket(ticket), roots: batchFields(event, fields).map(digest) };
  });
}

// A recovery plan names each logical input and effect once, even if the
// original sender transmitted the same delivery more than once.
function snapshotPlan(items) {
  const inputs = new Set();
  const effects = new Set();
  const plan = snapshotList(items, item => {
    const [ticket, event, prior] = batchFields(item, ["ticket", "event", "prior"]);
    need(prior === "ABSENT" || prior === "MATCH", "INVALID_PRIOR");
    const roots = batchFields(event, fields).map(digest);
    const [resource, input, effect] = roots;
    const inputKey = resource + input;
    const effectKey = resource + effect;
    need(!inputs.has(inputKey) && !effects.has(effectKey), "OVERLAPPING_PLAN");
    inputs.add(inputKey);
    effects.add(effectKey);
    return { ticket: snapshotTicket(ticket), roots, prior };
  });
  need(plan.some(row => row.prior === "ABSENT"), "NO_STATE_CHANGE");
  return plan;
}

function planRoot(plan, beforeRoot, afterRoot) {
  need(digest(beforeRoot) !== digest(afterRoot), "NO_STATE_CHANGE");
  return domainHash(DOMAIN + ":reconciliation", { beforeRoot, afterRoot, plan });
}

// Retain this digest before dispatch. An unchanged row leaves no delta
// between the two checkpoints, so they cannot identify its omission.
export function reconciliationRoot(items, beforeRoot, afterRoot) {
  return planRoot(snapshotPlan(items), beforeRoot, afterRoot);
}

function snapshotMoves(items) {
  return snapshotList(items, item => {
    const [resource, ticket, destination] = batchFields(item, ["resource", "ticket", "destination"]);
    return { resource: digest(resource), ticket: snapshotTicket(ticket), destination: region(destination) };
  });
}

// The manifest covers every retained row on the selected shards, including
// other resources sharing a shard. Check the same rows used for the root.
function checkManifest(moves, manifest, messages) {
  const selected = new Set(moves.map(move => shardOf(move.resource)));
  const covered = new Set();
  const pending = new Set(manifest);
  need(pending.size === manifest.length, "DUPLICATE_MANIFEST_ROW");
  for (const message of messages) {
    const shard = shardOf(message.resource);
    if (!selected.has(shard)) continue;
    const key = JSON.stringify(fields.map(field => message[field]));
    need(pending.delete(key), "MANIFEST_MISMATCH");
    covered.add(shard);
  }
  need(pending.size === 0 && covered.size === selected.size, "MANIFEST_MISMATCH");
}

// Separate initialization from recovery. Missing files and stale retained
// checkpoints must fail before the first new delivery. No repair or eviction.
export function createInbox(path, capacity) {
  need(Number.isSafeInteger(capacity) && capacity > 0 && capacity <= MAX_ROWS, "INVALID_CAPACITY");
  closeSync(openSync(path, "wx", 0o600));
  return connect(path, capacity);
}

export function openInbox(path, expectedRoot) {
  need(lstatSync(path).isFile(), "MISSING_INBOX");
  return connect(path, undefined, expectedRoot);
}

// Recovery must not guess which root to open at or return a writer handle.
// The only operation checks both supplied pins inside one transaction.
export function reconcileInboxAt(path, items, beforeRoot, afterRoot, expectedPlanRoot) {
  need(lstatSync(path).isFile(), "MISSING_INBOX");
  const inbox = connect(path, undefined, undefined, { readOnly: true });
  try {
    return inbox.reconcileBatchAt(items, beforeRoot, afterRoot, expectedPlanRoot);
  } finally {
    inbox.close();
  }
}

function connect(path, capacity, expectedRoot, { readOnly = false } = {}) {
  const db = new DatabaseSync(path, { readOnly });
  function transaction(work) {
    db.exec("BEGIN IMMEDIATE");
    try {
      const value = work();
      db.exec("COMMIT");
      return value;
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
  }
  try {
    db.exec("PRAGMA busy_timeout=3000");
    if (readOnly) {
      need(db.prepare("PRAGMA journal_mode").get().journal_mode === "wal", "WAL_REQUIRED");
      need(db.prepare("PRAGMA page_count").get().page_count <= 4096, "DATABASE_LIMIT");
    } else {
      need(db.prepare("PRAGMA journal_mode=WAL").get().journal_mode === "wal", "WAL_REQUIRED");
      need(db.prepare("PRAGMA max_page_count=4096").get().max_page_count === 4096, "DATABASE_LIMIT");
      db.exec("PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=64");
    }
    if (capacity !== undefined) transaction(() => {
      db.exec("CREATE TABLE budget(capacity INTEGER NOT NULL) STRICT;" +
        "CREATE TABLE routes(shard INTEGER PRIMARY KEY, owner TEXT NOT NULL, generation INTEGER NOT NULL) STRICT;" +
        "CREATE TABLE messages(resource TEXT NOT NULL, input TEXT NOT NULL, effect TEXT NOT NULL, " +
        "evidence TEXT NOT NULL, PRIMARY KEY(resource,input), UNIQUE(resource,effect)) STRICT");
      db.prepare("INSERT INTO budget VALUES(?)").run(capacity);
      const add = db.prepare("INSERT INTO routes VALUES(?, 'region-0', 1)");
      for (let shard = 0; shard < SHARDS; shard++) add.run(shard);
    });
    const limit = db.prepare("SELECT capacity FROM budget").get().capacity;
    need(Number.isSafeInteger(limit) && limit > 0 && limit <= MAX_ROWS, "INVALID_CAPACITY");
    const lookup = db.prepare("SELECT owner,generation FROM routes WHERE shard=?");
    const transfer = db.prepare("UPDATE routes SET owner=?, generation=generation+1 WHERE shard=?");
    const find = db.prepare("SELECT input,effect,evidence FROM messages WHERE resource=? AND (input=? OR effect=?)");
    const count = db.prepare("SELECT count(*) AS n FROM messages");
    const insert = db.prepare("INSERT INTO messages VALUES(?,?,?,?)");

    function route(resource) {
      const shard = shardOf(resource);
      const { owner, generation } = lookup.get(shard);
      return Object.freeze({ claim_label: "[EXP]", shard, owner, generation });
    }
    function current(resource, ticket) {
      const expected = route(resource);
      need(ticket.shard === expected.shard && ticket.owner === expected.owner &&
        ticket.generation === expected.generation, "STALE_WRITER");
      return expected;
    }
    function handoff(resource, ticket, destination) {
      const { shard, owner, generation } = current(resource, ticket);
      need(destination !== owner, "SAME_OWNER");
      need(generation < Number.MAX_SAFE_INTEGER, "GENERATION_LIMIT");
      need(transfer.run(destination, shard).changes === 1, "INVALID_INBOX");
      return route(resource);
    }
    function move(resource, ticket, destination) {
      const snapshot = { ...ticket };
      region(destination);
      return transaction(() => handoff(resource, snapshot, destination));
    }
    function observe(ticket, [resource, input, effect, evidence]) {
      // The route and both uniqueness checks share the same writer lock.
      current(resource, ticket);
      const previous = find.get(resource, input, effect);
      if (!previous) return "ABSENT";
      return previous.input === input && previous.effect === effect && previous.evidence === evidence
        ? "MATCH" : "CONFLICT";
    }
    function record(ticket, roots) {
      const status = observe(ticket, roots);
      if (status !== "ABSENT") return status === "MATCH" ? "REPLAY" : "CONFLICT";
      need(count.get().n < limit, "INBOX_FULL");
      insert.run(...roots);
      return "RECORDED";
    }
    function deliver(ticket, event) {
      const roots = eventRoots(event);
      const snapshot = { ...ticket };
      return transaction(() => record(snapshot, roots));
    }
    function orderedMessages() {
      return db.prepare("SELECT * FROM messages ORDER BY resource,input").all();
    }
    function snapshotCheckpoint(messages = orderedMessages()) {
      const routes = db.prepare("SELECT * FROM routes ORDER BY shard").all();
      need(routes.length === SHARDS && messages.length <= limit, "INVALID_INBOX");
      const root = domainHash(DOMAIN + ":checkpoint", { limit, routes, messages });
      return Object.freeze({ claim_label: "[EXP]", root, count: messages.length });
    }
    function recordBatch(batch) {
      let recorded = 0;
      for (const { ticket, roots } of batch) {
        const result = record(ticket, roots);
        need(result !== "CONFLICT", "BATCH_CONFLICT");
        if (result === "RECORDED") recorded++;
      }
      return Object.freeze({ claim_label: "[EXP]", recorded, replayed: batch.length - recorded,
        checkpoint: snapshotCheckpoint() });
    }
    function deliverBatch(items) {
      const batch = snapshotBatch(items);
      return transaction(() => recordBatch(batch));
    }
    // Compare the complete predecessor inside BEGIN IMMEDIATE. A valid route
    // alone cannot detect a commit on a different shard. Never infer a pin.
    function atRoot(expectedRoot, batch, work) {
      return transaction(() => {
        const messages = orderedMessages();
        const checkpoint = snapshotCheckpoint(messages);
        need(checkpoint.root === expectedRoot, "CHECKPOINT_MISMATCH");
        return work(batch, checkpoint, messages);
      });
    }
    function deliverBatchAt(items, expectedRoot) {
      return atRoot(digest(expectedRoot), snapshotBatch(items), recordBatch);
    }
    function transferBatch(moves) {
      const shards = new Set();
      const tickets = moves.map(({ resource, ticket, destination }) => {
        const shard = shardOf(resource);
        need(!shards.has(shard), "DUPLICATE_SHARD");
        shards.add(shard);
        return handoff(resource, ticket, destination);
      });
      return Object.freeze({ claim_label: "[EXP]", tickets: Object.freeze(tickets),
        checkpoint: snapshotCheckpoint() });
    }
    function moveBatchAt(items, expectedRoot) {
      return atRoot(digest(expectedRoot), snapshotMoves(items), transferBatch);
    }
    function moveReviewedBatchAt(items, events, expectedRoot) {
      // A full read-only manifest can exceed the write batch limit. Copy all
      // caller data before locking. No manifest entries are ever inserted.
      const manifest = snapshotList(events, event => JSON.stringify(batchFields(event, fields).map(digest)), limit);
      return atRoot(digest(expectedRoot), snapshotMoves(items), (moves, checkpoint, messages) => {
        checkManifest(moves, manifest, messages);
        return transferBatch(moves);
      });
    }
    // Inspect committed rows without attempting delivery. The caller retains
    // the expected root separately. Opening a handle with a pin only checks it
    // at open time, so check again within the observation transaction.
    function observeBatch(items, expectedRoot) {
      return atRoot(digest(expectedRoot), snapshotBatch(items), (batch, checkpoint) => {
        const observations = batch.map(({ ticket, roots }) => observe(ticket, roots));
        return Object.freeze({ claim_label: "[EXP]", checkpoint, observations: Object.freeze(observations) });
      });
    }
    // Resolve the *state* of a possible delivery without issuing it. The
    // caller retains both roots and the plan before dispatch. Reconstruct
    // the opposite side so two unrelated but individually valid snapshots
    // cannot be treated as one batch transition.
    function reconcileBatchAt(items, beforeRoot, afterRoot, expectedPlanRoot) {
      const plan = snapshotPlan(items);
      need(planRoot(plan, beforeRoot, afterRoot) === digest(expectedPlanRoot), "PLAN_ROOT_MISMATCH");
      return transaction(() => {
        const rows = orderedMessages();
        const checkpoint = snapshotCheckpoint(rows);
        const applied = checkpoint.root === afterRoot;
        need(applied || checkpoint.root === beforeRoot, "CHECKPOINT_MISMATCH");
        const inserted = new Map();
        for (const { ticket, roots, prior } of plan) {
          need(observe(ticket, roots) === (applied ? "MATCH" : prior), "PLAN_MISMATCH");
          if (prior === "ABSENT") {
            const [resource, input, effect, evidence] = roots;
            inserted.set(resource + input, { resource, input, effect, evidence });
          }
        }
        let opposite;
        if (applied) {
          opposite = rows.filter(row => !inserted.has(row.resource + row.input));
          need(opposite.length + inserted.size === rows.length, "PLAN_MISMATCH");
        } else {
          // Digests are fixed-length ASCII. Use the same byte order as
          // SQLite ORDER BY resource,input, independent of the host locale.
          opposite = [...rows, ...inserted.values()].sort((a, b) => {
            const x = a.resource + a.input;
            const y = b.resource + b.input;
            return x < y ? -1 : x > y ? 1 : 0;
          });
        }
        need(snapshotCheckpoint(opposite).root === (applied ? beforeRoot : afterRoot), "PLAN_MISMATCH");
        return Object.freeze({ claim_label: "[EXP]", observation: applied ? "MATCH" : "UNKNOWN",
          checkpoint, executionAuthorized: false, retryAuthorized: false, productionAuthorized: false });
      });
    }
    function checkpoint() {
      return transaction(snapshotCheckpoint);
    }
    if (expectedRoot !== undefined) need(checkpoint().root === digest(expectedRoot), "CHECKPOINT_MISMATCH");
    return Object.freeze({ route, move, deliver, deliverBatch, deliverBatchAt, moveBatchAt,
      moveReviewedBatchAt, observeBatch, reconcileBatchAt, checkpoint, close: () => db.close() });
  } catch (error) {
    db.close();
    throw error;
  }
}
