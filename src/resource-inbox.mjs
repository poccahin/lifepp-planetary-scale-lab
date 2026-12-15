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

// Fenced inboxes reserve one fixed-width control cell per resource before
// accepting any traffic. The original inbox format and roots stay unchanged.
const EMPTY = "sha256:" + "0".repeat(64);
const fenceSchema = "CREATE TABLE fences(resource TEXT PRIMARY KEY, stop TEXT NOT NULL) STRICT";
const guardSchema = "CREATE TRIGGER fence_delivery BEFORE INSERT ON messages BEGIN " +
  "SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM fences WHERE resource=NEW.resource) " +
  "THEN RAISE(ABORT,'UNREGISTERED_RESOURCE') " +
  "WHEN (SELECT stop FROM fences WHERE resource=NEW.resource)<>'" + EMPTY + "' " +
  "THEN RAISE(ABORT,'RESOURCE_RETIRED') END; END";

function controlDigest(value) {
  need(digest(value) !== EMPTY, "EMPTY_DIGEST");
  return value;
}

export function createFencedInbox(path, capacity, resources) {
  const roster = snapshotList(resources, controlDigest, MAX_ROWS);
  need(new Set(roster).size === roster.length, "DUPLICATE_RESOURCE");
  need(Number.isSafeInteger(capacity) && capacity > 0 && capacity <= MAX_ROWS, "INVALID_CAPACITY");
  closeSync(openSync(path, "wx", 0o600));
  return connect(path, capacity, undefined, { roster });
}

// Read only. A lost reply can be attributed to this state transition only
// when removing that one stop yields the entire independently retained root.
export function reconcileRetirementAt(path, resource, stop, beforeRoot) {
  need(lstatSync(path).isFile(), "MISSING_INBOX");
  const inbox = connect(path, undefined, undefined, { readOnly: true });
  try {
    return inbox.reconcileStop(controlDigest(resource), controlDigest(stop), digest(beforeRoot));
  } finally {
    inbox.close();
  }
}

// [EXP] Review the complete inventory of the selected shards, including
// enrolled resources with no messages. No signer, network or release path.
const observationFlags = Object.freeze({ claim_label: "[EXP]", executionAuthorized: false,
  retryAuthorized: false, productionAuthorized: false });
const compare = (a, b) => a < b ? -1 : a > b ? 1 : 0;

function snapshotInventory(value, pinned) {
  const names = ["moves", "messages", "controls"];
  if (pinned) names.push("beforeRoot", "afterRoot");
  const [steps, rows, cells, beforeRoot, afterRoot] = batchFields(value, names);
  const shards = new Set();
  const moves = snapshotMoves(steps).map(({ resource, ticket, destination }) => {
    const shard = shardOf(controlDigest(resource));
    need(shard === ticket.shard, "STALE_WRITER");
    need(!shards.has(shard), "DUPLICATE_SHARD");
    need(ticket.owner !== destination, "SAME_OWNER");
    need(ticket.generation < Number.MAX_SAFE_INTEGER, "GENERATION_LIMIT");
    shards.add(shard);
    return { resource, ticket: { claim_label: "[EXP]", ...ticket }, destination };
  });

  const registered = new Set();
  const controls = snapshotList(cells, item => {
    const [resource, stop] = batchFields(item, ["resource", "stop"]);
    need(shards.has(shardOf(controlDigest(resource))) && !registered.has(resource), "INVALID_CONTROL");
    registered.add(resource);
    return { resource, stop: stop === null ? null : controlDigest(stop) };
  }, MAX_ROWS).sort((a, b) => compare(a.resource, b.resource));
  for (const { resource } of moves) need(registered.has(resource), "UNREGISTERED_RESOURCE");

  // A complete selected inventory may legitimately have zero messages.
  const inputs = new Set(), effects = new Set();
  const empty = Array.isArray(rows) && Object.getPrototypeOf(rows) === Array.prototype &&
    Object.getOwnPropertyDescriptor(rows, "length").value === 0 && Reflect.ownKeys(rows).length === 1;
  const messages = empty ? [] : snapshotList(rows, item => {
    const [resource, input, effect, evidence] = batchFields(item, fields).map(digest);
    need(registered.has(resource), "UNREGISTERED_RESOURCE");
    need(!inputs.has(resource + input) && !effects.has(resource + effect), "DUPLICATE_MANIFEST_ROW");
    inputs.add(resource + input);
    effects.add(resource + effect);
    return { resource, input, effect, evidence };
  }, MAX_ROWS).sort((a, b) => compare(a.resource + a.input, b.resource + b.input));

  if (!pinned) return { moves, messages, controls };
  need(controlDigest(beforeRoot) !== controlDigest(afterRoot), "NO_STATE_CHANGE");
  return { moves, messages, controls, beforeRoot, afterRoot };
}

function handoffDigest(plan) {
  return domainHash(DOMAIN + ":fenced-handoff", plan);
}

export function fencedHandoffRoot(plan) {
  return handoffDigest(snapshotInventory(plan, true));
}

function checkedPlan(value, expected) {
  const plan = snapshotInventory(value, true);
  need(handoffDigest(plan) === controlDigest(expected), "PLAN_ROOT_MISMATCH");
  return plan;
}

function readHandoff(path, plan) {
  need(lstatSync(path).isFile(), "MISSING_INBOX");
  const db = connect(path, undefined, undefined, { readOnly: true });
  try {
    return db.reviewHandoff(plan);
  } finally {
    db.close();
  }
}

// The caller must supply the predecessor and separately reviewed inventory.
// Review does not lock the future or give permission to execute a move.
export function reviewFencedHandoff(path, inventory, beforeRoot) {
  const plan = snapshotInventory(inventory, false);
  return readHandoff(path, { ...plan, beforeRoot: controlDigest(beforeRoot) });
}

export function reconcileFencedHandoffAt(path, plan, expectedPlanRoot) {
  return readHandoff(path, checkedPlan(plan, expectedPlanRoot));
}

// [EXP] Retain the exact plans and ordered stop transitions outside the
// inbox. A handoff pin already commits to both checkpoints and its inventory.
function snapshotPath(steps) {
  let last;
  const seen = new Set();
  const records = snapshotList(steps, item => {
    need(item && typeof item === "object", "INVALID_STEP");
    const kind = Object.getOwnPropertyDescriptor(item, "kind")?.value;
    let record;
    if (kind === "HANDOFF") {
      const [tag, value, planRoot] = batchFields(item, ["kind", "plan", "planRoot"]);
      need(tag === kind, "INVALID_STEP");
      record = { kind, plan: checkedPlan(value, planRoot), planRoot };
    } else {
      const [tag, resource, stop, beforeRoot, afterRoot] =
        batchFields(item, ["kind", "resource", "stop", "beforeRoot", "afterRoot"]);
      need(tag === "RETIRE" && tag === kind, "INVALID_STEP");
      record = { kind, resource: controlDigest(resource), stop: controlDigest(stop),
        beforeRoot: controlDigest(beforeRoot), afterRoot: controlDigest(afterRoot) };
    }
    const { beforeRoot, afterRoot } = record.plan ?? record;
    if (last === undefined) seen.add(beforeRoot);
    else need(last === beforeRoot, "DISCONNECTED_PATH");
    need(!seen.has(afterRoot), "REPEATED_CHECKPOINT");
    seen.add(afterRoot);
    last = afterRoot;
    return record;
  });
  const commitments = records.map(step => step.kind === "HANDOFF"
    ? { kind: step.kind, planRoot: step.planRoot } : step);
  return { records, last, root: domainHash(DOMAIN + ":fenced-path", commitments) };
}

export function fencedPathRoot(steps) {
  return snapshotPath(steps).root;
}

// No predecessor fallback. The host must authenticate the latest complete
// checkpoint and the ordered path independently of the copy under review.
export function reconcileFencedPathAt(path, steps, expectedPathRoot, latestRoot) {
  need(arguments.length === 4, "INVALID_PATH");
  const history = snapshotPath(steps);
  need(history.root === controlDigest(expectedPathRoot), "PATH_ROOT_MISMATCH");
  need(history.last === controlDigest(latestRoot), "CHECKPOINT_MISMATCH");
  need(lstatSync(path).isFile(), "MISSING_INBOX");
  const inbox = connect(path, undefined, undefined, { readOnly: true });
  try {
    return inbox.reconcilePath(history);
  } finally {
    inbox.close();
  }
}

function connect(path, capacity, expectedRoot, { readOnly = false, roster } = {}) {
  const db = new DatabaseSync(path, { readOnly });
  let fenced = false;
  function checkSchema() {
    const schema = db.prepare("SELECT name,sql FROM sqlite_schema WHERE name IN ('fences','fence_delivery')").all();
    if (schema.length === 0) return false;
    need(schema.length === 2 && schema.some(row => row.name === "fences" && row.sql === fenceSchema) &&
      schema.some(row => row.name === "fence_delivery" && row.sql === guardSchema), "INVALID_FENCES");
    return true;
  }
  function transaction(work) {
    db.exec("BEGIN IMMEDIATE");
    try {
      if (fenced) need(checkSchema(), "INVALID_FENCES");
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
      if (roster) {
        db.exec(fenceSchema);
        db.exec(guardSchema);
        const cell = db.prepare("INSERT INTO fences VALUES(?,?)");
        for (const resource of roster) cell.run(resource, EMPTY);
      }
      db.prepare("INSERT INTO budget VALUES(?)").run(capacity);
      const add = db.prepare("INSERT INTO routes VALUES(?, 'region-0', 1)");
      for (let shard = 0; shard < SHARDS; shard++) add.run(shard);
    });
    // The trigger also runs for INSERTs made by the previous writer binary.
    // Neither a subsequent handoff nor a restart can clear a control cell.
    fenced = checkSchema();
    if (fenced && !roster && !readOnly) digest(expectedRoot);
    const controls = fenced ? db.prepare("SELECT resource,stop FROM fences ORDER BY resource") : null;
    const lookupStop = fenced ? db.prepare("SELECT stop FROM fences WHERE resource=?") : null;
    function cells() {
      const rows = controls.all();
      need(rows.length > 0 && rows.length <= MAX_ROWS, "INVALID_FENCES");
      for (const row of rows) {
        controlDigest(row.resource);
        digest(row.stop);
      }
      return rows;
    }
    function stopFor(resource) {
      need(fenced, "FENCED_INBOX_REQUIRED");
      const cell = lookupStop.get(resource);
      need(cell, "UNREGISTERED_RESOURCE");
      return digest(cell.stop);
    }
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
      if (fenced) need(stopFor(roots[0]) === EMPTY, "RESOURCE_RETIRED");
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
    function orderedRoutes() {
      return db.prepare("SELECT * FROM routes ORDER BY shard").all();
    }
    function snapshotCheckpoint(messages = orderedMessages(), fences, routes = orderedRoutes()) {
      need(routes.length === SHARDS && messages.length <= limit, "INVALID_INBOX");
      const root = fenced
        ? domainHash(DOMAIN + ":fenced-checkpoint", { limit, routes, messages, fences: fences ?? cells() })
        : domainHash(DOMAIN + ":checkpoint", { limit, routes, messages });
      return Object.freeze({ claim_label: "[EXP]", root, count: messages.length });
    }
    function retire(resource, stop) {
      controlDigest(resource);
      controlDigest(stop);
      return transaction(() => {
        const prior = stopFor(resource);
        need(prior === EMPTY || prior === stop, "STOP_CONFLICT");
        if (prior === EMPTY) {
          const update = db.prepare("UPDATE fences SET stop=? WHERE resource=? AND stop=?");
          need(update.run(stop, resource, EMPTY).changes === 1 && stopFor(resource) === stop, "INVALID_FENCES");
        }
        return Object.freeze({ claim_label: "[EXP]", status: prior === EMPTY ? "RETIRED" : "REPLAY",
          checkpoint: snapshotCheckpoint(), executionAuthorized: false, retryAuthorized: false,
          productionAuthorized: false });
      });
    }
    function reconcileStop(resource, stop, beforeRoot) {
      return transaction(() => {
        const saved = stopFor(resource);
        need(saved === EMPTY || saved === stop, "STOP_CONFLICT");
        const rows = cells();
        const messages = orderedMessages();
        const checkpoint = snapshotCheckpoint(messages, rows);
        const restored = rows.map(row => row.resource === resource ? { resource, stop: EMPTY } : row);
        need(snapshotCheckpoint(messages, restored).root === beforeRoot, "CHECKPOINT_MISMATCH");
        return Object.freeze({ claim_label: "[EXP]", observation: saved === stop ? "MATCH" : "UNKNOWN",
          checkpoint, executionAuthorized: false, retryAuthorized: false, productionAuthorized: false });
      });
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
    // All rows come from one SQLite snapshot. Check both directions of
    // the transition by changing only the reviewed owner/generation pairs.
    // An identical final state does not identify the process that wrote it.
    function reviewTransition(plan, allowAfter) {
      need(fenced, "FENCED_INBOX_REQUIRED");
      return checkTransition(plan, allowAfter, orderedMessages(), cells(), orderedRoutes()).result;
    }

    function checkTransition(plan, allowAfter, messages, fences, routes) {
      const checkpoint = snapshotCheckpoint(messages, fences, routes);
      const applied = allowAfter && checkpoint.root === plan.afterRoot;
      need(applied || checkpoint.root === plan.beforeRoot, "CHECKPOINT_MISMATCH");

      const selected = new Set(plan.moves.map(x => x.ticket.shard));
      const included = row => selected.has(shardOf(row.resource));
      const controls = fences.filter(included);
      need(controls.length === plan.controls.length && controls.every((cell, i) =>
        cell.resource === plan.controls[i].resource && cell.stop === (plan.controls[i].stop ?? EMPTY)),
        "CONTROL_MISMATCH");
      const retained = messages.filter(included);
      need(retained.length === plan.messages.length && retained.every((row, i) =>
        fields.every(key => row[key] === plan.messages[i][key])), "MANIFEST_MISMATCH");

      const opposite = routes.slice();
      for (const { ticket, destination } of plan.moves) {
        const { shard, owner, generation } = ticket;
        const prior = { shard, owner, generation };
        const next = { shard, owner: destination, generation: generation + 1 };
        const required = applied ? next : prior;
        const actual = routes[shard];
        need(actual.shard === shard && actual.owner === required.owner &&
          actual.generation === required.generation, "STALE_WRITER");
        opposite[shard] = applied ? prior : next;
      }
      const otherRoot = snapshotCheckpoint(messages, fences, opposite).root;
      if (plan.afterRoot === undefined) {
        need(otherRoot !== plan.beforeRoot, "NO_STATE_CHANGE");
        const result = Object.freeze({ ...observationFlags, beforeRoot: plan.beforeRoot, afterRoot: otherRoot,
          planRoot: handoffDigest({ ...plan, afterRoot: otherRoot }) });
        return { result, opposite };
      }
      need(otherRoot === (applied ? plan.beforeRoot : plan.afterRoot), "CHECKPOINT_MISMATCH");
      const result = Object.freeze({ ...observationFlags, observation: applied ? "MATCH" : "UNKNOWN",
        checkpoint, planRoot: handoffDigest(plan) });
      return { result, opposite };
    }

    // Fold a retained path backwards in memory under one read transaction.
    // No table, route or stop is restored. Every checkpoint covers all shards.
    function reconcilePath({ records, last, root }) {
      need(fenced, "FENCED_INBOX_REQUIRED");
      return transaction(() => {
        const messages = orderedMessages();
        let fences = cells(), routes = orderedRoutes();
        const checkpoint = snapshotCheckpoint(messages, fences, routes);
        need(checkpoint.root === last, "CHECKPOINT_MISMATCH");
        let handoffs = 0, retirements = 0;
        for (let i = records.length - 1; i >= 0; --i) {
          const step = records[i];
          if (step.kind === "HANDOFF") {
            const { result, opposite } = checkTransition(step.plan, true, messages, fences, routes);
            need(result.observation === "MATCH", "CHECKPOINT_MISMATCH");
            routes = opposite;
            handoffs++;
          } else {
            // The after root is fixed by the latest checkpoint or the next
            // transition's verified predecessor. A replay is not a transition.
            const index = fences.findIndex(cell => cell.resource === step.resource);
            need(index >= 0 && fences[index].stop === step.stop, "STOP_MISMATCH");
            fences[index] = { resource: step.resource, stop: EMPTY };
            need(snapshotCheckpoint(messages, fences, routes).root === step.beforeRoot, "CHECKPOINT_MISMATCH");
            retirements++;
          }
        }
        return Object.freeze({ ...observationFlags, observation: "MATCH", checkpoint, pathRoot: root,
          handoffs, retirements });
      });
    }

    function moveFencedBatchAt(value, expectedPlanRoot) {
      const plan = checkedPlan(value, expectedPlanRoot);
      return transaction(() => {
        reviewTransition(plan, false);
        const { tickets, checkpoint } = transferBatch(plan.moves);
        need(checkpoint.root === plan.afterRoot, "CHECKPOINT_MISMATCH");
        return Object.freeze({ ...observationFlags, status: "MOVED",
          planRoot: expectedPlanRoot, checkpoint, tickets });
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
            // A closed cell cannot be the unchanged predecessor of an
            // insertion. Matching digests alone would describe an impossible batch.
            if (fenced) need(stopFor(resource) === EMPTY, "RESOURCE_RETIRED");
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
    const control = readOnly ? { reconcileStop, reconcilePath, reviewHandoff: plan => transaction(() => reviewTransition(plan, true)) }
      : fenced ? { retire, moveFencedBatchAt } : {};
    return Object.freeze({ ...control, route, move, deliver, deliverBatch, deliverBatchAt, moveBatchAt,
      moveReviewedBatchAt, observeBatch, reconcileBatchAt, checkpoint, close: () => db.close() });
  } catch (error) {
    db.close();
    throw error;
  }
}
