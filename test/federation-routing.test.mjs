import test from "node:test";
import assert from "node:assert/strict";
import { createRoutingTable, SparseSubjectIndex, aggregateCommitments } from "../src/federation/routing.mjs";

const cells = [
  { id: "cell-a", field: "field-a", region: "west", weight: 1 },
  { id: "cell-b", field: "field-b", region: "west", weight: 1 },
  { id: "cell-e", field: "field-e", region: "east", weight: 1 }
];
const table = (revision, placements = cells) => createRoutingTable({ planet: "earth", revision, cells: placements });

test("regional placement is deterministic and adding ring points only migrates shards to the new cell", () => {
  const before = table(1);
  const reordered = table(1, [...cells].reverse());
  const after = table(2, [...cells, { id: "cell-c", field: "field-a", region: "west", weight: 1 }]);
  assert.equal(before.root, reordered.root);
  let moved = 0;
  for (let i = 0; i < 2_048; i++) {
    const subject = `subject-${i}`;
    const old = before.locate("lab", subject, "west");
    assert.deepEqual(old, reordered.locate("lab", subject, "west"));
    const next = after.locate("lab", subject, "west");
    assert.equal(old.shard, next.shard);
    if (old.cell !== next.cell) {
      moved++;
      assert.equal(next.cell, "cell-c");
    }
    assert.equal(after.locate("lab", subject, "east").cell, "cell-e");
  }
  assert.ok(moved > 0 && moved < 2_048);
});

test("cross-region discovery keeps compute placement, H3 resolution and CAI tier separate", () => {
  const initial = table(1);
  const index = new SparseSubjectIndex(initial, 1);
  const s = { namespace: "lab", subject: "device-1", region: "east", h3Resolution: 15, caiTier: 10 };
  assert.equal(index.discover(s.namespace, s.subject), null);
  const route = index.register(s);
  assert.deepEqual(index.register(s), route);
  assert.equal(index.size, 1);
  assert.throws(() => index.register({ ...s, region: "west" }), /SUBJECT_METADATA_CONFLICT/);
  assert.throws(() => index.register({ ...s, caiTier: 11 }), /INVALID_INDEPENDENT_DIMENSION/);
  assert.throws(() => index.register({ ...s, subject: "device-2" }), /INDEX_BUDGET/);
  assert.throws(() => index.adopt(table(2, cells.slice(0, 2))), /REVISION_REJECTED/);
  index.adopt(table(2));
  assert.throws(() => index.adopt(initial), /REVISION_REJECTED/);
  assert.deepEqual(index.discover(s.namespace, s.subject), {
    ...route, revision: 2, routing_root: table(2).root, h3_resolution: 15, cai_tier: 10
  });
});

test("field, region and planet commitment roots bind an epoch and routing revision", () => {
  const t = table(1);
  const common = { epoch: 3, routing_root: t.root, root: `sha256:${"a".repeat(64)}` };
  const a = { ...common, cell: "cell-a" };
  const e = { ...common, cell: "cell-e" };
  const result = aggregateCommitments(t, 3, [a, e]);
  assert.deepEqual(result, aggregateCommitments(t, 3, [e, a]));
  assert.equal(result.cell_count, 2);
  assert.equal(result.region_count, 2);
  assert.equal(result.protocol_finality_proved, false);
  assert.notEqual(result.root, aggregateCommitments(t, 3, [a]).root);
  assert.throws(() => aggregateCommitments(t, 3, [a, a]), /INVALID_CELL_COMMITMENT/);
  assert.throws(() => aggregateCommitments(table(2), 3, [a]), /INVALID_CELL_COMMITMENT/);
});
