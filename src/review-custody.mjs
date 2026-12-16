// [EXP] Append opaque references to a dedicated inbox, never the business inbox.
// Verification, the original attempt identity and the latest pin belong to the host.
import { lstatSync } from "node:fs";
import { types } from "node:util";
import { domainHash } from "./canonical.mjs";
import { createInbox, openInbox, reconcileInboxAt, reconciliationRoot } from "./resource-inbox.mjs";

const DOMAIN = "lifepp:scale-lab:review-custody:v1";
const INBOX = "lifepp:scale-lab:resource-inbox:v1";
const LIMIT = 64; // One enrollment plus up to 63 immutable review references.
const routes = Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 }));
const hash = (suffix, value) => domainHash(DOMAIN + ":" + suffix, value);
const checkpoint = messages => domainHash(INBOX + ":checkpoint", { limit: LIMIT, routes, messages });
const pristine = checkpoint([]);

function need(ok, code = "INVALID_REVIEW") {
  if (!ok) throw new Error(code);
}

function digest(value) {
  need(typeof value === "string" && /^sha256:(?!0{64}$)[0-9a-f]{64}$/.test(value));
  return value;
}

function field(object, name) {
  const prop = Object.getOwnPropertyDescriptor(object, name);
  need(prop?.enumerable && Object.hasOwn(prop, "value"));
  return prop.value;
}

function record(input, names) {
  need(input && typeof input === "object" && !types.isProxy(input) &&
    Object.getPrototypeOf(input) === Object.prototype && Reflect.ownKeys(input).length === names.length);
  return Object.fromEntries(names.map(name => [name, digest(field(input, name))]));
}

function snapshot(items) {
  need(!types.isProxy(items) && Array.isArray(items) && Object.getPrototypeOf(items) === Array.prototype &&
    items.length < LIMIT && Reflect.ownKeys(items).length === items.length + 1);
  return Array.from({ length: items.length }, (_, i) =>
    record(field(items, i), ["position", "conflict", "review", "binding"]));
}

function regular(path) {
  need(typeof path === "string" && path !== ":memory:" && !path.startsWith("file:"), "INVALID_STORE");
  const stat = lstatSync(path);
  need(stat.isFile() && stat.nlink === 1, "INVALID_STORE");
}

export function pinReviewCustody(identity) {
  need(arguments.length === 1);
  const pin = record(identity, ["resource", "effect", "attempt"]);
  const resource = hash("enrollment", pin);
  const header = { resource, input: hash("header-input", resource),
    effect: hash("header-effect", resource), evidence: hash("header", pin) };
  const shard = Number.parseInt(domainHash(INBOX + ":shard", resource).slice(7, 15), 16) % routes.length;
  const ticket = { claim_label: "[EXP]", ...routes[shard] };

  function row(item) {
    return { resource, input: hash("review", [resource, item.review]),
      effect: hash("binding", [resource, item.binding]), evidence: hash("record", [resource, item]) };
  }

  function state(items) {
    need(items.length < LIMIT, "REVIEW_LIMIT");
    const conflicts = new Map(), reviews = new Set(), bindings = new Set();
    for (const { position, conflict, review, binding } of items) {
      need(!reviews.has(review) && !bindings.has(binding), "DUPLICATE_REVIEW");
      need(!conflicts.has(conflict) || conflicts.get(conflict) === position, "CONFLICT_POSITION");
      conflicts.set(conflict, position);
      reviews.add(review);
      bindings.add(binding);
    }
    const messages = [header, ...items.map(row)].sort((a, b) => a.input < b.input ? -1 : a.input > b.input ? 1 : 0);
    const report = Object.freeze({ claim_label: "[EXP]", observation: "MATCH", root: checkpoint(messages),
      positions: new Set(conflicts.values()).size, conflicts: conflicts.size, reviews: items.length,
      executionAuthorized: false, retryAuthorized: false, productionAuthorized: false });
    return { messages, report };
  }

  function root(items) {
    need(arguments.length === 1);
    return state(snapshot(items)).report.root;
  }

  function commit(db, messages, before, after) {
    try {
      const reply = db.deliverBatchAt(messages.map(event => ({ ticket, event })), before);
      need(reply.recorded === messages.length && !reply.replayed && reply.checkpoint.root === after,
        "CUSTODY_UNRESOLVED");
    } finally {
      db.close();
    }
  }

  // A crash between file creation and enrollment leaves an unusable file.
  // Recovery cannot adopt it, initialize over it or infer an identity from it.
  function create(path) {
    need(arguments.length === 1 && typeof path === "string" && path !== ":memory:" && !path.startsWith("file:"));
    const initial = root([]);
    commit(createInbox(path, LIMIT), [header], pristine, initial);
    return initial;
  }

  function appendAt(path, prior, added, beforeRoot, afterRoot) {
    need(arguments.length === 5);
    const old = snapshot(prior), extra = snapshot(added);
    need(extra.length > 0, "NO_STATE_CHANGE");
    const { report } = state([...old, ...extra]);
    need(state(old).report.root === digest(beforeRoot) && report.root === digest(afterRoot) &&
      beforeRoot !== afterRoot, "CHECKPOINT_MISMATCH");
    regular(path);
    // deliverBatchAt repeats the entire predecessor comparison under its SQLite writer lock.
    commit(openInbox(path, beforeRoot), extra.map(row), beforeRoot, afterRoot);
    return report;
  }

  function inspectAt(path, items, expectedRoot) {
    need(arguments.length === 3);
    const { messages, report } = state(snapshot(items));
    need(report.root === digest(expectedRoot), "CHECKPOINT_MISMATCH");
    regular(path);
    // The pristine root is only a reconstruction aid. Never return a match
    // for an empty, uninitialized inbox, even when the caller expects no reviews.
    const plan = messages.map(event => ({ ticket, event, prior: "ABSENT" }));
    const planRoot = reconciliationRoot(plan, pristine, expectedRoot);
    const read = reconcileInboxAt(path, plan, pristine, expectedRoot, planRoot);
    need(read.observation === "MATCH" && read.checkpoint.count === messages.length &&
      read.checkpoint.root === expectedRoot, "CUSTODY_UNRESOLVED");
    return report;
  }

  return Object.freeze({ claim_label: "[EXP]", root, create, appendAt, inspectAt });
}
