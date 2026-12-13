// [EXP] Opaque local records only.
import assert from "node:assert/strict";
import test from "node:test";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { domainHash } from "../src/canonical.mjs";
import { pinEffectSlot } from "../src/effect-slot.mjs";
import { createInbox } from "../src/resource-inbox.mjs";

const hash = n => domainHash("lifepp:scale-lab:effect-slot-test:v1", n);
const [resource, effect, root, input, decision] = [1, 2, 3, 4, 5].map(hash);
const pin = { resource, effect };
const spec = { root, input, decision };

function database(t) {
  const dir = mkdtempSync(join(tmpdir(), "effect-slot-"));
  const db = createInbox(join(dir, "local.sqlite"), 12);
  t.after(() => { db.close(); rmSync(dir, { recursive: true, force: true }); });
  return db;
}

test("slot and record are detached; decision binds the exact stable keys", () => {
  const scoped = { ...pin }, row = { ...spec };
  const slot = pinEffectSlot(scoped);
  scoped.effect = hash(10);
  const event = slot.event(row);
  row.input = hash(11);
  const bytes = JSON.stringify({ decision, effect, input, resource, root });
  const evidence = "sha256:" + createHash("sha256")
    .update("lifepp:scale-lab:effect-slot:v1\0" + bytes).digest("hex");
  assert.deepEqual(event, { resource, input, effect, evidence });
  assert.ok(Object.isFrozen(slot) && Object.isFrozen(event));
  const another = pinEffectSlot({ effect, resource });
  assert.deepEqual(another.event({ decision, input, root }), event);
  for (const key of Object.keys(pin)) {
    assert.notEqual(pinEffectSlot({ ...pin, [key]: hash(8) }).event(spec).evidence, evidence);
  }
  for (const key of Object.keys(spec)) {
    assert.notEqual(slot.event({ ...spec, [key]: hash(9) }).evidence, evidence);
  }
});

test("no caller metadata, aliases, getters, hidden fields or noncanonical identities", () => {
  const slot = pinEffectSlot(pin);
  for (const [obj, parse] of [[pin, pinEffectSlot], [spec, slot.event]]) {
    const reject = candidate => assert.throws(() => parse(candidate), /INVALID_SLOT/);
    for (const key of Object.keys(obj)) {
      for (const value of [0, null, true, undefined, {}, "sha256:" + "0".repeat(64),
        hash(1).toUpperCase(), hash(2).slice(1), hash(3) + "\n"]) reject({ ...obj, [key]: value });
      const missing = { ...obj };
      delete missing[key];
      reject(missing);
      reject(Object.defineProperty({ ...obj }, key, { get() { assert.fail("getter ran"); } }));
      reject(Object.defineProperty({ ...obj }, key, { enumerable: false }));
    }
    for (const key of ["namespace", "roster", "actor", "channel", "nonce", "ticket", Symbol()]) {
      reject({ ...obj, [key]: hash(8) });
    }
    for (const invalid of [null, [], Object.create(obj), Object.assign(Object.create(null), obj)]) reject(invalid);
  }
  assert.throws(() => slot.event({ ...spec, effect: hash(10) }), /INVALID_SLOT/);
});

test("same effect or same input conflicts across root changes, with atomic batch rollback", t => {
  const db = database(t);
  const slot = pinEffectSlot(pin);
  const ticket = db.route(resource);
  const event = slot.event(spec);
  const adjacent = pinEffectSlot({ resource, effect: hash(9) });
  const initial = db.checkpoint();
  assert.equal(db.deliverBatchAt([{ ticket, event }], initial.root).recorded, 1);
  const committed = db.checkpoint();
  const alternate = slot.event({ root: hash(12), input: hash(13), decision: hash(14) });
  const free = adjacent.event({ ...spec, input: hash(15) });
  for (const conflict of [alternate, slot.event({ ...spec, root: hash(16) }),
    slot.event({ ...spec, decision: hash(17) }), adjacent.event(spec)]) {
    assert.equal(db.deliver(ticket, conflict), "CONFLICT");
    assert.deepEqual(db.checkpoint(), committed);
  }
  assert.throws(() => db.deliverBatchAt([{ ticket, event: free }, { ticket, event: alternate }],
    committed.root), /BATCH_CONFLICT/);
  assert.deepEqual(db.checkpoint(), committed);
  assert.deepEqual(db.observeBatch([event, free, alternate].map(event => ({ ticket, event })),
    committed.root).observations, ["MATCH", "ABSENT", "CONFLICT"]);
  assert.equal(db.deliver(ticket, free), "RECORDED");
  assert.equal(db.checkpoint().count, 2);
});

test("the adapter preserves pre-existing conflict keys and cannot silently replace old evidence", t => {
  const db = database(t);
  const ticket = db.route(resource);
  const old = { resource, input, effect, evidence: hash(18) };
  assert.equal(db.deliver(ticket, old), "RECORDED");
  const stored = db.checkpoint();
  const slot = pinEffectSlot(pin);
  assert.equal(db.deliver(ticket, slot.event(spec)), "CONFLICT");
  assert.equal(db.deliver(ticket, slot.event({ ...spec, input: hash(19) })), "CONFLICT");
  assert.equal(db.deliver(ticket, old), "REPLAY");
  assert.deepEqual(db.checkpoint(), stored);
});
