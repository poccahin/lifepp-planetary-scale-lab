// [EXP] Two local shards, one SQLite file. No acknowledgment in either run.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { domainHash } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

if (process.argv[2] === "--batch-child") {
  const { path, root, commit, batch } = JSON.parse(readFileSync(0, "utf8"));
  const writer = openInbox(path, root);
  if (commit) writer.deliverBatch(batch);
  process.exit(77); // No close, IPC or result.
}

const digest = value => domainHash("lifepp:scale-lab:inbox-crash:v1", value);
const events = [0, 1, 2].map(n => ({
  resource: digest(n % 2), input: digest(["input", n]), effect: digest(["effect", n]), evidence: digest(["body", n])
}));
function expected(count) {
  const routes = Array.from({ length: 64 }, (_, shard) => ({ shard, owner: "region-0", generation: 1 }));
  const messages = events.slice(0, count).sort((a, b) => a.resource < b.resource ? -1 : 1);
  const root = domainHash("lifepp:scale-lab:resource-inbox:v1:checkpoint", { limit: 2, routes, messages });
  return { claim_label: "[EXP]", count, root };
}

test("[EXP] identical silent exits before and after a batch commit require checkpoint-bound observation", t => {
  const dir = mkdtempSync(join(tmpdir(), "inbox-observe-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  // Retain both model checkpoints before either child starts.
  const empty = expected(0), full = expected(2);
  for (const commit of [false, true]) {
    const path = join(dir, commit ? "after.db" : "before.db");
    const inbox = createInbox(path, 2);
    const items = events.map(event => ({ event, ticket: inbox.route(event.resource) }));
    inbox.close();
    assert.notEqual(items[0].ticket.shard, items[1].ticket.shard);
    const child = spawnSync(process.execPath, [fileURLToPath(import.meta.url), "--batch-child"], {
      encoding: "utf8", timeout: 20000, input: JSON.stringify({ path, root: empty.root, commit, batch: items.slice(0, 2) })
    });
    assert.ifError(child.error);
    assert.equal(child.status, 77, child.stderr);
    assert.equal(child.stdout, "");
    const checkpoint = commit ? full : empty;
    const reader = openInbox(path, checkpoint.root);
    try {
      assert.throws(() => reader.observeBatch(items, commit ? empty.root : full.root), /CHECKPOINT_MISMATCH/);
      const result = reader.observeBatch(items, checkpoint.root);
      const observations = commit ? ["MATCH", "MATCH", "ABSENT"] : ["ABSENT", "ABSENT", "ABSENT"];
      assert.deepEqual(result, { claim_label: "[EXP]", checkpoint, observations });
      assert.ok([result, result.checkpoint, result.observations].every(Object.isFrozen));
      assert.deepEqual(reader.checkpoint(), checkpoint);
    } finally { reader.close(); }
  }
});
