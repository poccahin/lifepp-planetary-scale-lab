// [EXP] Exhaust a local manifest over two occupied shards and opaque digests.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const digest = value => domainHash("lifepp:scale-lab:reviewed-subsets:v1", value);
const left = digest(5), alias = digest(11), right = digest(0);
// Fixed vectors. The expected membership never comes from a database route or reply.
const shards = new Map([[left, 61], [alias, 61], [right, 4]]);
const event = (resource, n) => ({
  resource, input: digest(["input", n]), effect: digest(["effect", n]), evidence: digest(["body", n])
});
// Three resources share the same non-resource fields. One resource has two inputs.
const rows = [event(left, 0), event(right, 0), event(alias, 0), event(left, 1)];
const key = row => Buffer.from(row.resource + row.input);
const messages = [...rows].sort((a, b) => key(a).compare(key(b)));

test("[EXP] reviewed migration matches every subset of two shards and four rows", t => {
  const dir = mkdtempSync(join(tmpdir(), "reviewed-subsets-"));
  const path = join(dir, "inbox.sqlite");
  const db = createInbox(path, rows.length);
  let peer;
  t.after(() => { peer?.close(); db.close(); rmSync(dir, { recursive: true, force: true }); });
  const routes = Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 }));
  const ticket = resource => ({ claim_label: "[EXP]", ...routes[shards.get(resource)] });
  const entries = () => rows.map(event => ({ event, ticket: ticket(event.resource) }));
  const pin = records => ({
    claim_label: "[EXP]", count: records.length,
    root: domainHash("lifepp:scale-lab:resource-inbox:v1:checkpoint", { limit: rows.length, routes, messages: records })
  });
  db.deliverBatchAt(entries(), pin([]).root);
  peer = openInbox(path, pin(messages).root);
  function check() {
    const expected = pin(messages);
    assert.deepEqual(peer.observeBatch(entries(), expected.root), {
      claim_label: "[EXP]", checkpoint: expected, observations: rows.map(() => "MATCH")
    });
  }
  function transfer(moves, manifest) {
    const result = db.moveReviewedBatchAt(moves, manifest, pin(messages).root);
    for (const { resource, destination } of moves) {
      const route = routes[shards.get(resource)];
      route.owner = destination;
      route.generation++;
    }
    assert.deepEqual(result, {
      claim_label: "[EXP]", checkpoint: pin(messages), tickets: moves.map(m => ticket(m.resource))
    });
    check();
  }

  let accepted = 0;
  for (const selected of [[], [left], [right], [right, left]]) {
    const moving = new Set(selected.map(resource => shards.get(resource)));
    for (let mask = 0; mask < 1 << rows.length; mask++) {
      const moves = selected.map(resource => ({ resource, ticket: ticket(resource), destination: "region-1" }));
      const manifest = rows.filter((_, i) => mask & (1 << i));
      const exact = rows.every(row => manifest.includes(row) === moving.has(shards.get(row.resource)));
      if (!moving.size || !exact) {
        const reason = moves.length && manifest.length ? /MANIFEST_MISMATCH/ : /INVALID_BATCH/;
        assert.throws(() => db.moveReviewedBatchAt(moves, manifest, pin(messages).root), reason);
        check();
        continue;
      }
      accepted++;
      transfer(moves, manifest);
      transfer(selected.map(resource => ({ resource, ticket: ticket(resource), destination: "region-0" })),
        [...manifest].reverse());
      assert.throws(() => db.moveReviewedBatchAt(moves, manifest, pin(messages).root), /STALE_WRITER/);
      check();
    }
  }
  assert.equal(accepted, 3);
});
