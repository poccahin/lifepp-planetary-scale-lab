import test from "node:test";
import assert from "node:assert/strict";
import { copyFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";
import { measureInbox, verifyMeasurement } from "../scripts/measure-inbox.mjs";

const hash = value => domainHash("lifepp:scale-lab:inbox-test:v1", value);
const first = { resource: hash("r"), input: hash("i"), effect: hash("e"), evidence: hash("body") };
const second = { ...first, input: hash("i2"), effect: hash("e2") };

function setup(t, limit = 2) {
  const directory = mkdtempSync(join(tmpdir(), "inbox-test-"));
  const path = join(directory, "messages.sqlite");
  const db = createInbox(path, limit);
  const handles = new Set([db]);
  t.after(() => {
    for (const handle of handles) handle.close();
    rmSync(directory, { recursive: true, force: true });
  });
  return { db, path, close(handle) { handle.close(); handles.delete(handle); },
    reopen(root) {
      const other = openInbox(path, root);
      handles.add(other);
      return other;
    } };
}

test("same input or same effect conflicts regardless of changed evidence, in either order", t => {
  const variants = [
    { ...first, evidence: hash("other") },
    { ...first, effect: second.effect },
    { ...first, input: second.input }
  ];
  for (const variant of variants) {
    for (const [winner, loser] of [[first, variant], [variant, first]]) {
      const { db } = setup(t);
      const ticket = db.route(first.resource);
      assert.equal(db.deliver(ticket, winner), "RECORDED");
      const before = db.checkpoint();
      assert.equal(db.deliver(ticket, loser), "CONFLICT");
      assert.equal(db.deliver(ticket, winner), "REPLAY");
      assert.deepEqual(db.checkpoint(), before);
    }
  }
});

test("independent handles fence stale migration and delivery, including owner ABA", t => {
  const { db, reopen } = setup(t);
  const other = reopen();
  const prior = db.route(first.resource);
  assert.equal(db.deliver(prior, first), "RECORDED");
  const moved = other.move(first.resource, prior, "region-2");
  assert.throws(() => db.move(first.resource, prior, "region-3"), /STALE_WRITER/);
  assert.throws(() => db.deliver(prior, second), /STALE_WRITER/);
  assert.equal(other.deliver(moved, first), "REPLAY");
  const restored = other.move(first.resource, moved, prior.owner);
  assert.equal(restored.generation, prior.generation + 2);
  assert.throws(() => db.deliver(prior, second), /STALE_WRITER/);
  assert.equal(db.deliver(restored, second), "RECORDED");
  assert.deepEqual(other.checkpoint(), db.checkpoint());
});

test("migration affects one shard only, distinct resources may share input and effect digests", t => {
  const { db } = setup(t);
  const old = db.route(first.resource);
  const other = { ...first, resource: hash("another-resource") };
  const elsewhere = db.route(other.resource);
  assert.notEqual(old.shard, elsewhere.shard);
  assert.throws(() => db.deliver(old, other), /STALE_WRITER/);
  db.move(first.resource, old, "region-3");
  assert.equal(db.deliver(elsewhere, other), "RECORDED");
  assert.equal(db.deliver(db.route(first.resource), first), "RECORDED");
  assert.equal(db.checkpoint().count, 2);
});

test("capacity survives reopen, rejects new rows and never evicts replay or conflict records", t => {
  const { db, reopen, close, path } = setup(t, 1);
  assert.throws(() => createInbox(path, 2), { code: "EEXIST" });
  assert.throws(() => openInbox(path + ".absent"), { code: "ENOENT" });
  const ticket = db.route(first.resource);
  close(db);
  const stale = path + ".old";
  copyFileSync(path, stale);
  const writer = reopen();
  writer.deliver(ticket, first);
  const pin = writer.checkpoint();
  close(writer);
  assert.throws(() => openInbox(stale, pin.root), /CHECKPOINT_MISMATCH/);
  const recovered = reopen(pin.root);
  assert.throws(() => recovered.deliver(ticket, second), /INBOX_FULL/);
  assert.equal(recovered.deliver(ticket, first), "REPLAY");
  assert.equal(recovered.deliver(ticket, { ...first, input: second.input }), "CONFLICT");
  assert.deepEqual(recovered.checkpoint(), pin);
});

test("malformed deliveries do not consume capacity, reads reject noncanonical roots", t => {
  const { db, path } = setup(t);
  const ticket = db.route(first.resource);
  for (const invalid of [
    { ...first, effect: "free text" }, { ...first, evidence: null },
    { ...first, extra: "discard me" }, { ...first, get evidence() { throw new Error("unsafe"); } }
  ]) assert.throws(() => db.deliver(ticket, invalid), /INVALID/);
  assert.throws(() => db.route(""), /INVALID_DIGEST/);
  assert.throws(() => createInbox(path, 4097), /INVALID_CAPACITY/);
  assert.throws(() => db.move(first.resource, ticket, "out-of-range"), /INVALID_REGION/);
  assert.equal(db.checkpoint().count, 0);
});

test("independent message orders converge to the same canonical checkpoint", t => {
  const { db: a } = setup(t);
  const { db: b } = setup(t);
  for (const event of [first, second]) a.deliver(a.route(event.resource), event);
  for (const event of [second, first]) b.deliver(b.route(event.resource), event);
  assert.deepEqual(a.checkpoint(), b.checkpoint());
});

test("four local processes contend, a fifth exits before ACK, migrated recovery reconciles", async () => {
  await assert.rejects(measureInbox(1026), /INVALID_SLOT_COUNT/);
  const { measurement_root, ...sample } = await measureInbox(16);
  assert.equal(sample.claim_label, "[M]");
  assert.equal(sample.attempts, 64);
  assert.equal(sample.recorded, 16);
  assert.equal(sample.replayed, 24);
  assert.equal(sample.conflicts, 24);
  assert.equal(sample.checkpoint.count, 17);
  assert.equal(sample.lost_ack_recovered, true);
  assert.equal(sample.runs.length, 4);
  assert.equal(sample.protocol_finality_proved, false);
  assert.equal(sample.planetary_live_scale_proved, false);
  assert.equal(measurement_root, domainHash("lifepp:scale-lab:inbox-contention:v1:measurement", sample));
  // Rehashing altered local evidence cannot make an impossible run consistent.
  for (const change of [
    report => { report.recorded++; },
    report => { report.runs.forEach(run => { run.results[3][0] = "RECORDED"; }); },
    report => { report.checkpoint.root = hash("substituted"); },
    report => { report.planetary_live_scale_proved = true; }
  ]) {
    const altered = structuredClone(sample);
    change(altered);
    const root = domainHash("lifepp:scale-lab:inbox-contention:v1:measurement", altered);
    assert.throws(() => verifyMeasurement({ ...altered, measurement_root: root }));
  }
});
