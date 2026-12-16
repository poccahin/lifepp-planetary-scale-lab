// [EXP] Local custody of opaque digests only.
import assert from "node:assert/strict";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createInbox } from "../src/resource-inbox.mjs";
import { pinReviewCustody } from "../src/review-custody.mjs";

const hash = data => domainHash("lifepp:scale-lab:review-custody-test:v1", data);
const pin = { resource: hash("resource"), effect: hash("effect"), attempt: hash("attempt") };
const item = (n, conflict = n, position = conflict) => ({
  position: hash(["position", position]), conflict: hash(["conflict", conflict]),
  review: hash(["review", n]), binding: hash(["binding", n])
});
const a = item(1), b = item(2, 1), c = item(3, 2, 1), d = item(4, 3, 2);

function file(t) {
  const dir = mkdtempSync(join(tmpdir(), "review-custody-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return join(dir, "custody.sqlite");
}

function match(report, root, positions, conflicts, reviews) {
  assert.ok(Object.isFrozen(report));
  assert.deepEqual(report, { claim_label: "[EXP]", observation: "MATCH", root, positions, conflicts, reviews,
    executionAuthorized: false, retryAuthorized: false, productionAuthorized: false });
}

// Recompute the ordinary inbox commitment from the stored rows independently
// of the custody projection. The enrollment consumes one of the 64 places.
function checkInbox(path, expectedRoot, reviews) {
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    const limit = db.prepare("SELECT capacity FROM budget").get().capacity;
    const routes = db.prepare("SELECT * FROM routes ORDER BY shard").all();
    const messages = db.prepare("SELECT * FROM messages ORDER BY resource,input").all();
    assert.deepEqual([limit, routes.length, messages.length], [64, 64, 1 + reviews]);
    assert.equal(domainHash("lifepp:scale-lab:resource-inbox:v1:checkpoint", { limit, routes, messages }),
      expectedRoot);
  } finally { db.close(); }
}

test("[EXP] repeated reviews of one conflict and distinct positions converge in any order", t => {
  const path = file(t), copy = file(t), scoped = { ...pin };
  const store = pinReviewCustody(scoped);
  assert.ok(Object.isFrozen(store));
  assert.equal(store.claim_label, "[EXP]");
  scoped.attempt = hash("changed");
  const first = [a, c], all = [a, b, c, d];
  const empty = store.root([]), partial = store.root(first), full = store.root(all);
  assert.equal(store.create(path), empty);
  match(store.inspectAt(path, [], empty), empty, 0, 0, 0);
  checkInbox(path, empty, 0);
  match(store.appendAt(path, [], first, empty, partial), partial, 1, 2, 2);
  match(store.appendAt(path, [c, a], [d, b], partial, full), full, 2, 3, 4);
  const reopened = pinReviewCustody(pin);
  assert.equal(reopened.root(all.toReversed()), full);
  match(reopened.inspectAt(path, [b, a, d, c], full), full, 2, 3, 4);
  assert.equal(reopened.create(copy), empty);
  match(reopened.appendAt(copy, [], all.toReversed(), empty, full), full, 2, 3, 4);
  for (const db of [path, copy]) checkInbox(db, full, 4);
});

test("[EXP] review, binding and conflict aliases fail inside one batch and across appends", t => {
  const path = file(t), store = pinReviewCustody(pin);
  const empty = store.create(path), before = store.root([a]), after = store.root([a, b]);
  store.appendAt(path, [], [a], empty, before);
  for (const alias of [a, { ...d, review: a.review }, { ...d, binding: a.binding },
    { ...d, conflict: a.conflict }]) {
    const reason = alias.review === a.review || alias.binding === a.binding ? /DUPLICATE_REVIEW/ : /CONFLICT_POSITION/;
    assert.throws(() => store.root([a, alias]), reason);
    assert.throws(() => store.appendAt(path, [a], [b, alias], before, after), reason);
    assert.throws(() => store.appendAt(path, [a], [alias], before, before), reason);
  }
  assert.throws(() => store.appendAt(path, [a], [], before, before), /NO_STATE_CHANGE/);
  match(store.inspectAt(path, [a], before), before, 1, 1, 1);
  match(store.appendAt(path, [a], [b], before, after), after, 1, 1, 2);
});

test("[EXP] all pin fields, the complete prior set and both checkpoint roots are required", t => {
  const path = file(t), store = pinReviewCustody(pin);
  const empty = store.create(path), prior = [a, d], before = store.root(prior), after = store.root([...prior, c]);
  store.appendAt(path, [], prior, empty, before);
  for (const name of Object.keys(pin)) {
    const other = pinReviewCustody({ ...pin, [name]: hash("other") });
    const wrong = other.root(prior);
    assert.notEqual(other.root([]), empty);
    assert.notEqual(wrong, before);
    assert.throws(() => other.inspectAt(path, prior, before));
    assert.throws(() => other.inspectAt(path, prior, wrong));
    assert.throws(() => other.appendAt(path, prior, [c], wrong, other.root([...prior, c])));
  }
  for (const changed of [[a], [a, d, b], ...Object.keys(d).map(key => [a, { ...d, [key]: hash("other") }])]) {
    const wrong = store.root(changed);
    assert.notEqual(wrong, before);
    assert.throws(() => store.inspectAt(path, changed, before));
    assert.throws(() => store.inspectAt(path, changed, wrong));
    assert.throws(() => store.appendAt(path, changed, [c], before, after));
    assert.throws(() => store.appendAt(path, changed, [c], wrong, store.root([...changed, c])));
  }
  assert.throws(() => store.inspectAt(path, prior, after));
  assert.throws(() => store.appendAt(path, prior, [c], empty, after));
  assert.throws(() => store.appendAt(path, prior, [c], before, store.root([...prior, b])));
  assert.throws(() => store.appendAt(path, prior, [b], before, after));
  checkInbox(path, before, 2);
});

test("[EXP] only plain, closed data and canonical nonzero digests may enter a review", t => {
  const path = file(t), store = pinReviewCustody(pin);
  const empty = store.create(path), after = store.root([a]);
  let calls = 0;
  const accessor = value => ({ enumerable: true, get() { calls++; return value; } });
  for (const [record, parse] of [[pin, pinReviewCustody], [a, row => store.root([row])]]) {
    for (const key of Object.keys(record)) {
      const missing = { ...record };
      delete missing[key];
      for (const value of [null, 1, "sha256:" + "0".repeat(64), hash(1).toUpperCase(), hash(2) + "\n"])
        assert.throws(() => parse({ ...record, [key]: value }));
      assert.throws(() => parse(missing));
      assert.throws(() => parse(Object.defineProperty({ ...record }, key, accessor(record[key]))));
      assert.throws(() => parse(Object.defineProperty({ ...record }, key, { enumerable: false })));
    }
    for (const bad of [null, Object.create(record), new Proxy(record, {}), { ...record, [Symbol()]: hash(9) },
      { ...record, executionAuthorized: true }]) assert.throws(() => parse(bad));
  }
  for (const bad of [null, Array(1), new Proxy([a], {}), Object.assign([a], { extra: true }),
    Object.defineProperty([a], "0", accessor(a)), Object.defineProperty([a], "0", { enumerable: false })]) {
    assert.throws(() => store.root(bad));
    assert.throws(() => store.appendAt(path, [], bad, empty, after));
    assert.throws(() => store.inspectAt(path, bad, empty));
  }
  assert.equal(calls, 0);
  assert.throws(() => pinReviewCustody(pin, true), /INVALID_REVIEW/);
  assert.throws(() => store.root([a], true), /INVALID_REVIEW/);
  assert.throws(() => store.appendAt(path, [], [a], empty, after, true), /INVALID_REVIEW/);
  assert.throws(() => store.inspectAt(path, [], empty, true), /INVALID_REVIEW/);
  match(store.inspectAt(path, [], empty), empty, 0, 0, 0);
});

test("[EXP] one enrollment and 63 reviews exhaust the dedicated inbox without eviction", t => {
  const path = file(t), store = pinReviewCustody(pin);
  const rows = Array.from({ length: 63 }, (_, i) => item(i));
  const empty = store.create(path), full = store.root(rows), excess = [...rows, item(63)];
  assert.throws(() => store.root(excess));
  assert.throws(() => store.appendAt(path, [], excess, empty, full));
  match(store.appendAt(path, [], rows, empty, full), full, 63, 63, 63);
  assert.throws(() => store.appendAt(path, rows, [item(63)], full, full), /REVIEW_LIMIT/);
  assert.throws(() => store.inspectAt(path, excess, full));
  match(store.inspectAt(path, rows.toReversed(), full), full, 63, 63, 63);
  checkInbox(path, full, 63);
});

test("[EXP] missing custody is never initialized by review and existing files are never replaced", t => {
  const path = file(t), store = pinReviewCustody(pin);
  const empty = store.root([]), after = store.root([a]);
  assert.throws(() => store.inspectAt(path, [], empty));
  assert.equal(existsSync(path), false);
  assert.throws(() => store.appendAt(path, [], [a], empty, after));
  assert.equal(existsSync(path), false);
  store.create(path);
  store.appendAt(path, [], [a], empty, after);
  const bytes = readFileSync(path);
  assert.throws(() => store.create(path));
  chmodSync(path, 0o400);
  match(store.inspectAt(path, [a], after), after, 1, 1, 1);
  assert.throws(() => store.inspectAt(path, [], empty));
  assert.deepEqual(readFileSync(path), bytes);
  checkInbox(path, after, 1);
});

test("[EXP] a pristine inbox without enrollment is not an empty custody history", t => {
  const path = file(t), store = pinReviewCustody(pin);
  const empty = store.root([]);
  createInbox(path, 64).close();
  const bytes = readFileSync(path);
  assert.throws(() => store.inspectAt(path, [], empty), /CUSTODY_UNRESOLVED/);
  assert.throws(() => store.appendAt(path, [], [a], empty, store.root([a])), /CHECKPOINT_MISMATCH/);
  assert.throws(() => store.create(path), { code: "EEXIST" });
  assert.deepEqual(readFileSync(path), bytes);
});
